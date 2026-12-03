"""What the model is shown for one call: the conversation read from the session log and made to fit the model's budget.

The log keeps everything; this decides the view only, and the same log always gives the same view, so a retried step is shown
what the first attempt was. The builder reads the session log and owns no activity or workflow logic."""
import logging
from dataclasses import dataclass

from agent_executor.context.config import ContextConfig
from agent_executor.context.tokens import counter_for
from agent_executor.context.window import fit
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


class ContextBuilder:
    def __init__(self, config: ContextConfig, session_log: SessionLog):
        self._config = config
        self._log = session_log

    async def view(self, req: ViewRequest) -> list[Message]:
        """The messages for the model call of `req.step`. Raises ContextTooLarge if the task and the newest step alone do not fit."""
        budget = self._config.limits_for(req.model).budget()
        entries = await self._log.read(req.tenant, req.session_id, seq_for(req.step, Kind.INPUT))
        fitted = fit(build_context(entries, req.step), budget, counter_for(req.model))
        if fitted.omitted or fitted.replaced:  # counts only: never the content of a conversation
            log.info("context for %s fitted to %s tokens: %s messages not shown, %s results replaced",
                     req.session_id, budget, fitted.omitted, fitted.replaced)
        return fitted.messages
