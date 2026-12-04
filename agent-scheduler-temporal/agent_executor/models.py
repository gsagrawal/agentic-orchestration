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
    history: list[dict]
    script: list[dict]
    loop: bool
    tenant: str = ""  # for the session log (row-level isolation); required when a session log is configured


@dataclass
class ToolCall:
    session_id: str
    step: int
    tool: str
    args: dict
    tenant: str = ""


@dataclass
class SessionEnd:
    session_id: str
    tenant: str


@dataclass
class HumanRequest:
    session_id: str
    step: int
    question: str
