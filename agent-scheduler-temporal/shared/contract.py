"""The contract between the session manager and the agent executor.

These are the only things the two services have to agree on: the names of the workflow and of what it
accepts, and the data that crosses between them. The manager's Temporal client (session_manager/client)
imports this file and never imports the executor's code; the executor's workflow imports it too and
binds its handlers to these names, so the two cannot drift apart.

No Temporal imports here: it is plain data.
"""
from dataclasses import dataclass, field
from datetime import datetime

from shared.agent import AgentVersion

# Where the executor listens, and what the workflow and its handlers are called.
TASK_QUEUE = "agent-executor"
WORKFLOW_NAME = "AgentSession"
UPDATE_REPLY = "reply"
UPDATE_REJECT = "reject"
SIGNAL_MESSAGE = "message"
SIGNAL_STOP = "stop"
QUERY_COUNTERS = "counters"
QUERY_OPEN_STEP = "open_step"


@dataclass
class Counters:
    """Per-session call counters, kept in the workflow. They count logical calls: a tool call that was
    retried on another worker is still one call (retries are Temporal's business, not the session's)."""

    model_calls: int = 0  # one per step, including the step where the agent finishes
    tool_calls: int = 0  # tool calls that were sent to the tool service (not the denied ones)
    tool_denied: int = 0  # refused by the agent's grants; nothing was sent
    tool_outcome_unknown: int = 0  # sent, but the answer was "outcome unknown" (also counted in tool_calls)
    tool_errors: int = 0  # the tool refused or failed (also counted in tool_calls), or the audit entry was invalid (not in tool_calls); the model was told why
    audit_unavailable: int = 0  # audit entries that could not be published; an allowed call is then not made (a denied one stays denied)
    tool_calls_by_tool: dict[str, int] = field(default_factory=dict)


@dataclass
class InboxMessage:
    """A message to the agent that is not in the session log yet. The first message of a session has no id."""

    content: str
    message_id: str | None = None


@dataclass
class SessionState:
    """Everything the loop needs to carry into the next run after continue-as-new."""

    step: int
    seen_message_ids: list[str]
    sandbox_created_before: bool
    sandbox_used: bool
    continued: int  # how many times this session has continued as new
    # Messages that arrived but are not in the session log yet (they are written just before the next model call). The
    # conversation itself is not carried: it lives in the session log, so what crosses a continue-as-new stays small.
    pending: list[InboxMessage] = field(default_factory=list)
    counters: Counters = field(default_factory=Counters)
    # When the session first started (workflow time). The active-run limit counts from here, so it
    # must survive continue-as-new: a fresh run must not get a fresh limit.
    started_at: datetime | None = None


@dataclass
class SessionInput:
    session_id: str
    tenant: str
    agent: AgentVersion
    message: str
    carry: SessionState | None = None  # None on the first run
    # Executor setting, set by the client (not part of the agent): continue-as-new after this many
    # steps in one run; 0 = only when Temporal suggests it.
    continue_after_steps: int = 0
    user: str = ""  # who started the session, for the audit trail


@dataclass
class SessionResult:
    """What the workflow returns: small and fixed in size, however long the session ran. Anything that
    only wants to know how it ended (the status endpoint) reads this. The conversation is in the session log."""

    status: str  # "finished", "step_cap", "stopped", "expired", "rejected" or "timed_out"
    steps: int
    continued: int = 0
    counters: Counters = field(default_factory=Counters)


@dataclass
class ReplyUpdate:
    """Argument of the `reply` workflow update. The workflow's validator refuses it unless `step` is
    the step waiting for a human and nothing has answered it yet."""

    step: int
    text: str


@dataclass
class RejectUpdate:
    """Argument of the `reject` workflow update; same validation as ReplyUpdate."""

    step: int
    reason: str


@dataclass
class MessageSignal:
    message_id: str  # a repeated id is dropped
    text: str
