"""What the model is shown for one call: the conversation read from the session log and made to fit the model's budget.

In order: stubs for large old results (for an agent that can read them back), then, as the last resort, dropping the oldest
whole steps. The log keeps everything; this
decides the view only, and the same log always gives the same view, so a retried step is shown what the first attempt was.

The builder reads the session log and owns no activity or workflow logic."""
import logging
from dataclasses import dataclass

from agent_executor.context.config import ContextConfig
from agent_executor.context.stub import make_stub, stub_old_results
from agent_executor.context.tokens import counter_for
from agent_executor.context.window import ContextTooLarge, fit
from agent_executor.session_log.context import Message, build_context
from agent_executor.session_log.models import Kind, seq_for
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
    def __init__(self, config: ContextConfig, session_log: SessionLog):
        self._config = config
        self._log = session_log

    async def view(self, req: ViewRequest) -> list[Message]:
        """The messages for the model call of `req.step`. Raises ContextTooLarge if the task and the newest step alone do not fit."""
        cfg = self._config
        budget, counter = cfg.limits_for(req.model).budget(), counter_for(req.model)
        entries = await self._log.read(req.tenant, req.session_id, seq_for(req.step, Kind.INPUT))

        messages, stubbed, shrink = build_context(entries, req.step), 0, None
        if req.can_fetch:  # the agent can read a result back, so a large old one is shown as a stub (and so is one too big to fit alone)
            messages, stubbed = stub_old_results(messages, req.step, counter, cfg.stubbing)
            shrink = lambda m, tokens: make_stub(m, tokens, cfg.stubbing.preview_chars)  # noqa: E731
        fitted = fit(messages, budget, counter, shrink)
        if fitted.omitted or fitted.replaced or stubbed:  # counts only: never the content of a conversation
            log.info("context for %s fitted to %s tokens: %s messages not shown, %s results replaced, %s stubbed",
                     req.session_id, budget, fitted.omitted, fitted.replaced, stubbed)
        return fitted.messages
