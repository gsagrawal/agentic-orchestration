"""What the session log stores: typed entries and their payloads. No I/O."""
import re
from dataclasses import dataclass
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict

# Ids end up in object-store keys, so only these characters are allowed (no "/" and no "..").
_SAFE_ID = re.compile(r"[A-Za-z0-9._:@-]{1,200}")

SEQ_SLOTS_PER_STEP = 4  # room for one more kind per step without renumbering


class Kind(str, Enum):
    MODEL_REPLY = "model_reply"  # written when the model returns, before any tool is dispatched
    TOOL_REQUEST = "tool_request"  # written before the tool runs (arguments, idempotency key)
    TOOL_RESULT = "tool_result"  # written after the tool returns


_KIND_ORDER = {Kind.MODEL_REPLY: 0, Kind.TOOL_REQUEST: 1, Kind.TOOL_RESULT: 2}


def seq_for(step: int, kind: Kind) -> int:
    """The entry's position in the session: deterministic, so a retry writes the same key."""
    return step * SEQ_SLOTS_PER_STEP + _KIND_ORDER[kind]


class SessionClosed(Exception):
    """The session has ended: nothing may be added to it (its retention clock is running)."""


class StaleAttempt(Exception):
    """A newer attempt already wrote this entry: the caller is a worker that was replaced and must stop."""


def check_id(name: str, value: str) -> str:
    if not isinstance(value, str) or not _SAFE_ID.fullmatch(value) or set(value) == {"."}:  # "." and ".." are paths
        raise ValueError(f"{name} {value!r} is empty or has characters that are not allowed")
    return value


# ---- the payload of each kind of entry: a pydantic model, so what is written and what is read back is checked ----

class _Payload(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class ModelReplyPayload(_Payload):
    action: dict[str, Any]  # what the model decided: {"do": "tool", "tool": ..., "args": ...}, {"do": "finish"}, ...


class ToolRequestPayload(_Payload):
    tool: str
    args: dict[str, Any]
    key: str  # the idempotency key the tool service sees


class ToolResultPayload(_Payload):
    status: str  # "ok", "error" or "outcome_unknown"
    value: Any = None


Payload = ModelReplyPayload | ToolRequestPayload | ToolResultPayload

PAYLOAD_MODELS: dict[Kind, type[_Payload]] = {
    Kind.MODEL_REPLY: ModelReplyPayload,
    Kind.TOOL_REQUEST: ToolRequestPayload,
    Kind.TOOL_RESULT: ToolResultPayload,
}


@dataclass(frozen=True)
class Entry:
    tenant: str
    session_id: str
    step: int
    kind: Kind
    attempt: int  # Temporal's attempt number of the activity that wrote it, for fencing
    payload: Payload

    def __post_init__(self):
        check_id("tenant", self.tenant)
        check_id("session_id", self.session_id)
        if self.step < 0 or self.attempt < 1:
            raise ValueError("step must be >= 0 and attempt >= 1")
        if not isinstance(self.payload, PAYLOAD_MODELS[self.kind]):
            raise ValueError(f"a {self.kind.value} entry needs a {PAYLOAD_MODELS[self.kind].__name__}, not {type(self.payload).__name__}")

    @property
    def seq(self) -> int:
        return seq_for(self.step, self.kind)
