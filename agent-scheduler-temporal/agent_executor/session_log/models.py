"""What the session log stores: typed entries and their payloads. No I/O."""
from dataclasses import dataclass
from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict

from shared.ids import check_id  # noqa: F401  (re-exported: ids end up in object-store keys)

SEQ_SLOTS_PER_STEP = 4  # room for one more kind per step without renumbering


class Kind(str, Enum):
    MODEL_REPLY = "model_reply"  # written when the model returns, before any tool is dispatched
    TOOL_REQUEST = "tool_request"  # written before the tool runs (arguments, idempotency key)
    TOOL_RESULT = "tool_result"  # written after the tool returns; also what the workflow writes for a call that was denied or never made
    HUMAN_REPLY = "human_reply"  # the answer (or the rejection) of a human the agent asked; takes the place of a tool result
    INPUT = "input"  # the messages that reach the agent before this step's model call (the first one, or later ones the user sent)
    SUMMARY = "summary"  # a summary of the conversation up to a step, written once, when the context outgrew its budget


# A step has a model reply and then either a tool call (request, result) or a question to a human (reply), so a human
# reply shares the slot of the tool result: the key (tenant, session, seq) then makes the two exclusive. Slot 3 was free.
_KIND_ORDER = {Kind.MODEL_REPLY: 0, Kind.TOOL_REQUEST: 1, Kind.TOOL_RESULT: 2, Kind.HUMAN_REPLY: 2, Kind.INPUT: 3}

# Kinds whose content is replayed as it is (a model reply is acted on again after a retry; an input is the user's own words,
# and a human reply is an answer the agent may need verbatim). Every other entry is a record of what a tool did: scrubbed.
REPLAYED_AS_IS = frozenset({Kind.MODEL_REPLY, Kind.INPUT, Kind.HUMAN_REPLY})


def seq_for(step: int, kind: Kind) -> int:
    """The entry's position in the session: deterministic, so a retry writes the same key.

    A summary is not part of a step: it stands for all the steps up to `step`. It takes a negative number, -(step + 1), so it
    cannot collide with any step's entries and needs no renumbering of what is stored. One summary per last step covered."""
    if kind is Kind.SUMMARY:
        return -(step + 1)
    return step * SEQ_SLOTS_PER_STEP + _KIND_ORDER[kind]


class SessionClosed(Exception):
    """The session has ended: nothing may be added to it (its retention clock is running)."""


class StaleAttempt(Exception):
    """A newer attempt already wrote this entry: the caller is a worker that was replaced and must stop."""


# ---- the payload of each kind of entry: a pydantic model, so what is written and what is read back is checked ----

class _Payload(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class ModelReplyPayload(_Payload):
    action: dict[str, Any]  # what the model decided: {"do": "tool", "tool": ..., "args": ...}, {"do": "finish"}, ...


class ToolRequestPayload(_Payload):
    tool: str
    args: dict[str, Any]
    key: str  # the idempotency key the tool service sees
    sandbox_recreated: bool = False  # the sandbox this call needed was gone and made again: the context tells the model


class ToolResultPayload(_Payload):
    status: str  # "ok", "error", "outcome_unknown", or "denied" (written by the workflow, for a call that was not made)
    value: Any = None
    tool: str | None = None  # the context names the tool of each result


class InputPayload(_Payload):
    messages: list[dict[str, Any]]  # each {"content": ...}, and a "message_id" for one the user sent during the session


class HumanReplyPayload(_Payload):
    content: str
    rejected: bool = False


class SummaryPayload(_Payload):
    """The conversation from `from_step` to `through_step`, in the model's own words, together with everything before it that an
    earlier summary already covered: each summary stands in for all the steps up to its own, and the newest one is used."""

    through_step: int  # the last step this summary covers (the entry's step as well)
    from_step: int  # the first step that was summarised afresh (the ones before it were already in the previous summary)
    text: str
    model: str  # the model that wrote it


Payload = ModelReplyPayload | ToolRequestPayload | ToolResultPayload | InputPayload | HumanReplyPayload | SummaryPayload

PAYLOAD_MODELS: dict[Kind, type[_Payload]] = {
    Kind.MODEL_REPLY: ModelReplyPayload,
    Kind.TOOL_REQUEST: ToolRequestPayload,
    Kind.TOOL_RESULT: ToolResultPayload,
    Kind.HUMAN_REPLY: HumanReplyPayload,
    Kind.INPUT: InputPayload,
    Kind.SUMMARY: SummaryPayload,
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
