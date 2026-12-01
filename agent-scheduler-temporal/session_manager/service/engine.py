"""The interface between the session manager and whatever runs sessions.

The manager (admission, quotas, who may talk to which session) depends only on this. Today the one
implementation is temporal_engine.TemporalClient. To move to another engine (an API call to a
different runner, a message queue) write another class with these methods; the manager does not
change. The executor side (workflow, activities, worker) is not behind this interface: it IS the
Temporal-specific part.

Contract notes, so another implementation behaves the same way:
- The engine is where sessions live: the manager keeps no state of its own. start() records who the
  session belongs to (tenant and user); count_running() and owner() read that back. They must agree
  with what start() was given, even if the manager restarts in between.
- start() hands over the agent version, which is pinned for the session. It must not return before
  the session is accepted, and it raises if it cannot be. If it cannot tell whether the session was
  started (a timeout, a lost response) it raises StartOutcomeUnknown, and the session may exist.
- count_running(tenant) is the number of that tenant's sessions that have not ended. It may lag a
  little behind start() on an engine with eventually consistent search; that is a limit of the
  engine, not something the manager can fix.
- list_sessions(tenant, limit) is that tenant's sessions, newest first, at most `limit`, each as a
  SessionSummary (id, who started it, status). Like count_running it may lag a little behind start().
- owner(session_id) is (tenant, user) of a session, or None if the engine does not know it.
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
  tool_denied, tool_outcome_unknown, tool_errors, audit_unavailable, tool_calls_by_tool: {tool name: count}), or None if the session
  cannot answer right now. It never raises for that: a status page must not fail because of it.
"""
import re
from dataclasses import dataclass
from enum import Enum
from typing import Protocol

from shared.agent import AgentVersion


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


@dataclass(frozen=True)
class SessionSummary:
    session_id: str
    started_by: str
    status: SessionStatus


# Tenant and user ids end up in an engine query and in workflow ids, so they are restricted.
IDENTIFIER_PATTERN = r"^[A-Za-z0-9_.-]{1,64}$"
_IDENTIFIER = re.compile(IDENTIFIER_PATTERN)


def check_identifier(value: str, what: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"{what} must match {IDENTIFIER_PATTERN}")
    return value


class StartOutcomeUnknown(Exception):
    """start() could not tell whether the session was started; it may exist. Carries its id, so the
    caller can look it up (a session that is not found afterwards did not start)."""

    def __init__(self, session_id: str):
        super().__init__(f"could not tell whether session {session_id} was started")
        self.session_id = session_id


class EngineUnavailable(Exception):
    """The session could not be reached or did not answer in time."""


class NotOpenStep(Exception):
    """The session is not waiting for a human at that step, or the step was already answered."""


class SessionEnded(Exception):
    """The session is over (finished, expired, stopped, timed out, failed): "gone"."""


class SessionEngine(Protocol):
    async def start(self, session_id: str, tenant: str, user: str, agent: AgentVersion, message: str) -> None: ...

    async def count_running(self, tenant: str) -> int: ...

    async def list_sessions(self, tenant: str, limit: int) -> list[SessionSummary]: ...

    async def owner(self, session_id: str) -> tuple[str, str] | None: ...

    async def status(self, session_id: str) -> SessionStatus: ...

    async def counters(self, session_id: str) -> dict | None: ...

    async def reply(self, session_id: str, step: int, text: str) -> None: ...

    async def reject(self, session_id: str, step: int, reason: str) -> None: ...

    async def message(self, session_id: str, message_id: str, text: str) -> None: ...

    async def stop(self, session_id: str) -> None: ...
