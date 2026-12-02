"""What the session log stores. Plain data, no I/O."""
from dataclasses import dataclass, field
from enum import Enum

from shared.ids import check_id  # noqa: F401  (re-exported: ids end up in object-store keys)


SEQ_SLOTS_PER_STEP = 4  # room for one more kind per step without renumbering


class Kind(str, Enum):
    MODEL_REPLY = "model_reply"  # written when the model returns, before any tool is dispatched
    TOOL_REQUEST = "tool_request"  # written before the tool runs (arguments, idempotency key)
    TOOL_RESULT = "tool_result"  # written after the tool returns; also what the workflow writes for a call that was denied or never made
    HUMAN_REPLY = "human_reply"  # the answer (or the rejection) of a human the agent asked; takes the place of a tool result
    INPUT = "input"  # the messages that reach the agent before this step's model call (the first one, or later ones the user sent)


# A step has a model reply and then either a tool call (request, result) or a question to a human (reply), so a human
# reply shares the slot of the tool result: the key (tenant, session, seq) then makes the two exclusive. Slot 3 was free.
_KIND_ORDER = {Kind.MODEL_REPLY: 0, Kind.TOOL_REQUEST: 1, Kind.TOOL_RESULT: 2, Kind.HUMAN_REPLY: 2, Kind.INPUT: 3}

# Kinds whose content is replayed as it is (a model reply is acted on again after a retry; an input is the user's own words,
# and a human reply is an answer the agent may need verbatim). Every other entry is a record of what a tool did: scrubbed.
REPLAYED_AS_IS = frozenset({Kind.MODEL_REPLY, Kind.INPUT, Kind.HUMAN_REPLY})


def seq_for(step: int, kind: Kind) -> int:
    """The entry's position in the session: deterministic, so a retry writes the same key."""
    return step * SEQ_SLOTS_PER_STEP + _KIND_ORDER[kind]


class SessionClosed(Exception):
    """The session has ended: nothing may be added to it (its retention clock is running)."""


class StaleAttempt(Exception):
    """A newer attempt already wrote this entry: the caller is a worker that was replaced and must stop."""


@dataclass(frozen=True)
class Entry:
    tenant: str
    session_id: str
    step: int
    kind: Kind
    attempt: int  # Temporal's attempt number of the activity that wrote it, for fencing
    payload: dict = field(default_factory=dict)

    def __post_init__(self):
        check_id("tenant", self.tenant)
        check_id("session_id", self.session_id)
        if self.step < 0 or self.attempt < 1:
            raise ValueError("step must be >= 0 and attempt >= 1")

    @property
    def seq(self) -> int:
        return seq_for(self.step, self.kind)
