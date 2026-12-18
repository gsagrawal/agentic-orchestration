"""What the model is shown for one call: the conversation read from the session log and made to fit the model's budget.

In order: stubs for large old results (for an agent that can read them back), a summary of the early conversation once the
context has grown near the budget, and, as the last resort, dropping the oldest whole steps. The log keeps everything; this
decides the view only, and the same log always gives the same view, so a retried step is shown what the first attempt was.

The builder reads and writes the session log (it stores the summaries it makes) but owns no activity or workflow logic."""
import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass

from agent_executor.context.config import ContextConfig
from agent_executor.context.stub import make_stub, stub_old_results
from agent_executor.context.summary import INSTRUCTION, SummaryRequest, choose_cutoff, material
from agent_executor.context.tokens import TokenCounter, counter_for
from agent_executor.context.window import ContextTooLarge, fit
from shared.scrub import scrub_text
from agent_executor.session_log.context import Message, build_context
from agent_executor.session_log.models import Entry, Kind, SummaryPayload, seq_for
from agent_executor.session_log.store import SessionLog

log = logging.getLogger("agent_executor.context")


@dataclass(frozen=True)
class ViewRequest:
    """What the builder needs to know about one model call."""

    tenant: str
    session_id: str
    step: int
    model: str
    can_fetch: bool  # the agent holds read_result, so a large old result may be shown as a stub


class ContextBuilder:
    def __init__(self, config: ContextConfig, session_log: SessionLog, summarise: Callable[[SummaryRequest], str]):
        self._config = config
        self._log = session_log
        self._summarise = summarise  # the model call that writes a summary

    async def view(self, req: ViewRequest, attempt: int) -> list[Message]:
        """The messages for the model call of `req.step`. Raises ContextTooLarge if the task and the newest step alone do not fit.
        `attempt` is the number the entries this call writes (a summary) are fenced by."""
        cfg = self._config
        budget, counter = cfg.limits_for(req.model).budget(), counter_for(req.model)
        entries = await self._log.read(req.tenant, req.session_id, seq_for(req.step, Kind.INPUT))

        def shown(messages: list[Message]) -> tuple[list[Message], int]:
            return stub_old_results(messages, req.step, counter, cfg.stubbing) if req.can_fetch else (messages, 0)

        summary = None
        if cfg.summaries.enabled:
            summary = await self._summary_if_due(entries, req, budget, counter, lambda ms: shown(ms)[0], attempt)
            if summary is not None:
                entries = [*entries, summary]
        messages, stubbed = shown(build_context(entries, req.step))
        shrink = (lambda m, tokens: make_stub(m, tokens, cfg.stubbing.preview_chars)) if req.can_fetch else None
        fitted = fit(messages, budget, counter, shrink)
        if fitted.omitted or fitted.replaced or stubbed or summary:  # counts only: never the content of a conversation
            log.info("context for %s fitted to %s tokens: %s messages not shown, %s results replaced, %s stubbed, summary through step %s",
                     req.session_id, budget, fitted.omitted, fitted.replaced, stubbed, summary.step if summary else "-")
        return fitted.messages

    async def _summary_if_due(
        self, entries: list[Entry], req: ViewRequest, budget: int, counter: TokenCounter,
        view_of: Callable[[list[Message]], list[Message]], attempt: int,
    ) -> Entry | None:
        """Makes (and stores) the summary the context is due, or returns the one a first attempt already stored."""
        cfg = self._config.summaries
        cutoff = choose_cutoff(entries, req.step, budget, counter, cfg, view_of)
        if cutoff is None:
            return None
        stored = await self._log.get(req.tenant, req.session_id, cutoff, Kind.SUMMARY)
        if stored is not None:  # a retry: the model that writes summaries is not paid twice
            return stored
        messages, from_step = material(entries, req.step, cutoff)
        writer = cfg.model or req.model
        # What goes to the summarising model has to fit its own window too; the oldest part is dropped if not.
        try:
            messages = fit(messages, self._config.limits_for(writer).budget(), counter_for(writer)).messages
        except ContextTooLarge:  # the summarising model's window cannot hold even one step: no summary now, the agent's own fit still applies
            log.warning("summary for %s not made: its input does not fit the window of %s", req.session_id, writer)
            return None
        request = SummaryRequest(req.session_id, writer, messages, INSTRUCTION.format(tokens=cfg.max_summary_tokens), cfg.max_summary_tokens)
        # A model call: blocking I/O, kept off the event loop. Scrubbed here, as the log does when it stores it, so that what is
        # checked against the budget below is the text that would be stored.
        text = scrub_text(await asyncio.to_thread(self._summarise, request))
        entry = Entry(req.tenant, req.session_id, cutoff, Kind.SUMMARY, attempt,
                      SummaryPayload(through_step=cutoff, from_step=from_step, text=text, model=writer))
        try:  # a summary that makes the context not fit would turn a call that fits without it into a failure: do not keep it
            fit(view_of(build_context([*entries, entry], req.step)), budget, counter)
        except ContextTooLarge:
            log.warning("summary for %s through step %s not kept: with it the context does not fit %s tokens", req.session_id, cutoff, budget)
            return None
        return await self._log.append(entry)
