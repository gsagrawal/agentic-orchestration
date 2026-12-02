"""The agent executor's own data and settings: what its workflow and activities pass around.

What crosses to the session manager (the workflow's input and result, the update and signal payloads)
is in shared/contract.py, not here. Nothing outside the executor should import this file."""
from dataclasses import dataclass

# How fast a dead worker is noticed. A tool call heartbeats every HEARTBEAT_INTERVAL_S; if Temporal
# sees none for HEARTBEAT_TIMEOUT_S it fails the attempt and retries it elsewhere. Without
# heartbeats the only signal would be the tool's whole start-to-close timeout (10-30 s here, and
# minutes for a real code tool). These values are ASSUMPTIONS chosen for tests, not tuned.
HEARTBEAT_INTERVAL_S = 1.0
HEARTBEAT_TIMEOUT_S = 3.0

# A tool call that fails because of infrastructure (not because of the tool or its arguments) is retried
# this many times in all, counting the first. Attempts lost to a dead worker count too. ASSUMPTION: 5, not
# tuned.
TOOL_MAX_ATTEMPTS = 5


@dataclass
class ModelRequest:
    session_id: str
    step: int
    history: list[dict]  # empty when the workflow schedules the call: the activity fills it in from the session log
    script: list[dict]
    loop: bool
    tenant: str = ""  # the session log's tenant (row-level isolation); the context is read from there, so it is required
    model: str = "default"  # picks the context budget
    can_fetch: bool = False  # the agent holds read_result, so a large old result may be shown as a stub


@dataclass
class SummaryRequest:
    """What a summary is made from (handed to the model that writes it). Not a Temporal payload: it is built and used inside one
    activity."""

    session_id: str
    model: str  # the model that writes it
    messages: list[dict]
    instruction: str
    max_tokens: int


@dataclass
class ToolCall:
    session_id: str
    step: int
    tool: str
    args: dict
    tenant: str = ""
    sandbox_recreated: bool = False  # the model must be told: kept in the request entry, so the context can say it


@dataclass
class LogEvent:
    """Something the workflow decided, to be written to the session log: the messages that reach the agent before a step, a
    tool call that was denied or never made, a human's answer. (The activities write the rest themselves.)"""

    session_id: str
    tenant: str
    step: int
    kind: str  # a session_log.models.Kind value
    payload: dict


@dataclass
class AuditCall:
    """What the executor tells the audit trail about a tool call before it is dispatched (or refused)."""

    session_id: str
    tenant: str
    user: str
    agent_id: str
    agent_version: int
    step: int
    tool: str
    args: dict
    decision: str  # "allowed" or "denied"
    ts: str  # workflow time (ISO 8601): the same on every retry, so a retried event is byte-identical to the first
    reason: str = ""


# The audit entry before a call is mandatory: if it cannot be published, the call is not made. It is tried this
# many times in all (with the backoff below) and then the model is told "audit unavailable". ASSUMPTION: 5, not tuned.
AUDIT_MAX_ATTEMPTS = 5

# The type of the error run_tool raises when it could not write the session log entry that goes before the effect. The tool
# has not run, so the workflow tells the model that, not "outcome unknown".
LOG_UNAVAILABLE = "SessionLogUnavailable"


@dataclass
class SessionEnd:
    session_id: str
    tenant: str


@dataclass
class HumanRequest:
    session_id: str
    step: int
    question: str
