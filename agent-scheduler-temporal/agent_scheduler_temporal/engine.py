"""The interface between the session manager and whatever runs sessions.

The manager (admission, quotas, who may talk to which session) depends only on this. Today the one
implementation is temporal_engine.TemporalEngine. To move to another engine (an API call to a
different runner, a message queue) write another class with these methods; the manager does not
change. The executor side (workflow, activities, worker) is not behind this interface: it IS the
Temporal-specific part.

Contract notes, so another implementation behaves the same way:
- start() hands over the agent version, which is pinned for the session. It must not return before
  the session is accepted, and it raises if it cannot be.
- status() never raises for an unknown session; it returns NOT_FOUND. For a session that ended it
  says how it ended.
- reply() and reject() answer the question the session is waiting on. They return only once the
  session has taken the answer, so the caller knows at once. They raise NotOpenStep if `step` is not
  the step waiting for a human or was already answered (the first of reply and reject wins),
  SessionEnded if the session is over, and EngineUnavailable if the session cannot answer in time
  (for example no worker is running). They must not wait forever.
- message() and stop() are fire and forget, delivered at-least-once and possibly late or twice: the
  session drops a repeated message id and acts on stop at its next step boundary.
- counters() returns the session's call counters as a plain dict (keys: model_calls, tool_calls,
  tool_denied, tool_outcome_unknown, tool_calls_by_tool: {tool name: count}), or None if the session
  cannot answer right now. It never raises for that: a status page must not fail because of it.
"""
from enum import Enum
from typing import Protocol

from agent_scheduler_temporal.agent import AgentVersion


class SessionStatus(Enum):
    """Where a session is, and if it ended, how. Anything other than RUNNING and NOT_FOUND is final."""

    RUNNING = "running"  # started and not yet ended (including waiting for a human)
    FINISHED = "finished"  # the agent said it was done
    STEP_CAP = "step_cap"  # stopped by its step cap (the backstop against a runaway loop)
    STOPPED = "stopped"  # someone asked it to stop (or the engine cancelled it)
    EXPIRED = "expired"  # waited for a human until the waiting timer ran out
    REJECTED = "rejected"  # a human rejected the question it asked
    TIMED_OUT = "timed_out"  # passed its active-run (lifetime) limit
    FAILED = "failed"  # the session itself failed (a bug or bad definition), or was terminated
    NOT_FOUND = "not_found"  # the engine has never heard of it


class EngineUnavailable(Exception):
    """The session could not be reached or did not answer in time."""


class NotOpenStep(Exception):
    """The session is not waiting for a human at that step, or the step was already answered."""


class SessionEnded(Exception):
    """The session is over (finished, expired, stopped, timed out, failed): "gone"."""


class SessionEngine(Protocol):
    async def start(self, session_id: str, tenant: str, agent: AgentVersion, message: str) -> None: ...

    async def status(self, session_id: str) -> SessionStatus: ...

    async def counters(self, session_id: str) -> dict | None: ...

    async def reply(self, session_id: str, step: int, text: str) -> None: ...

    async def reject(self, session_id: str, step: int, reason: str) -> None: ...

    async def message(self, session_id: str, message_id: str, text: str) -> None: ...

    async def stop(self, session_id: str) -> None: ...
