"""Executor-side data: what the workflow and activities pass around (JSON-serialised by Temporal).

The session manager must not import this module; its types live in agent.py."""
from dataclasses import dataclass, field
from datetime import datetime

from agent_scheduler_temporal.agent import AgentVersion

TASK_QUEUE = "agent-executor"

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
class Counters:
    """Per-session call counters, kept in the workflow. They count logical calls: a tool call that was
    retried on another worker is still one call (retries are Temporal's business, not the session's)."""

    model_calls: int = 0  # one per step, including the step where the agent finishes
    tool_calls: int = 0  # tool calls that were sent to the tool service (not the denied ones)
    tool_denied: int = 0  # refused by the agent's grants; nothing was sent
    tool_outcome_unknown: int = 0  # sent, but the answer was "outcome unknown" (also counted in tool_calls)
    tool_errors: int = 0  # the tool refused or failed (also counted in tool_calls); the model was told why
    tool_calls_by_tool: dict[str, int] = field(default_factory=dict)


@dataclass
class SessionState:
    """Everything the loop needs to carry into the next run after continue-as-new."""

    history: list[dict]
    step: int
    seen_message_ids: list[str]
    sandbox_created_before: bool
    sandbox_used: bool
    continued: int  # how many times this session has continued as new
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
    # Executor setting, set by the engine (not part of the agent): continue-as-new after this many
    # steps in one run; 0 = only when Temporal suggests it.
    continue_after_steps: int = 0


@dataclass
class SessionResult:
    """What the workflow returns: small and fixed in size, however long the session ran. Anything that
    only wants to know how it ended (the status endpoint) reads this and never the history, which is
    available separately through the workflow's `history` query."""

    status: str  # "finished", "step_cap", "stopped", "expired", "rejected" or "timed_out"
    steps: int
    continued: int = 0
    counters: Counters = field(default_factory=Counters)


@dataclass
class ModelRequest:
    session_id: str
    step: int
    history: list[dict]
    script: list[dict]
    loop: bool


@dataclass
class ToolCall:
    session_id: str
    step: int
    tool: str
    args: dict


@dataclass
class HumanRequest:
    session_id: str
    step: int
    question: str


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
