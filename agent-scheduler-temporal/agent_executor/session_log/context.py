"""The model's context, rebuilt from the session log. Pure: entries in, messages out, no I/O.

The log is the one place the conversation lives; the workflow holds progress only. A step's model call is shown every
entry before it, in this order within a step: the messages that reached the agent, the model's reply, a system note, then
the tool result or the human's answer. A tool request is not a message of its own: it is what the result belongs to."""
from typing import Any, Literal, TypedDict

from agent_executor.session_log.models import Entry, Kind


class Message(TypedDict, total=False):
    """One message in the model's context: a plain dict, because that is what goes to the model, with these keys and no others."""

    role: Literal["user", "assistant", "tool", "human", "system"]
    step: int  # the step it belongs to (a user message has none)
    content: str  # user, human and system messages
    message_id: str  # a user message sent during the session (not the first)
    action: dict[str, Any]  # assistant: what the model decided (a tool call, a question, finish)
    tool: str | None  # tool result: which tool
    status: str  # tool result: "ok", "error", "outcome_unknown" or "denied"
    value: Any  # tool result: what the tool returned (absent when denied)
    rejected: bool  # human: the human rejected the step instead of answering
    summary: bool  # system: this message stands in for the steps up to its own


SANDBOX_RECREATED = "The sandbox was recreated. Files created in earlier steps are gone."

# Order inside one step. (Not the seq: the seq only has to be unique per entry.)
_ORDER = {Kind.INPUT: 0, Kind.MODEL_REPLY: 1, Kind.TOOL_REQUEST: 2, Kind.TOOL_RESULT: 3, Kind.HUMAN_REPLY: 3}


def build_context(entries: list[Entry], for_step: int | None = None) -> list[dict]:
    """The messages for the model call of `for_step`: everything before it, plus the messages that arrived just before it.
    Its own reply (written already when the call is a retry), request and result are left out. None: the whole session
    (for tests and debugging)."""
    messages: list[dict] = []
    for e in sorted(entries, key=lambda e: (e.step, _ORDER[e.kind])):
        if for_step is not None and (e.step > for_step or (e.step == for_step and e.kind is not Kind.INPUT)):
            continue
        p = e.payload
        if e.kind is Kind.INPUT:
            messages.extend({"role": "user", **m} for m in p.messages)
        elif e.kind is Kind.MODEL_REPLY:
            messages.append({"role": "assistant", "step": e.step, "action": p.action})
        elif e.kind is Kind.TOOL_REQUEST:
            if p.sandbox_recreated:
                messages.append({"role": "system", "step": e.step, "content": SANDBOX_RECREATED})
        elif e.kind is Kind.TOOL_RESULT:
            # A denied call has no value: the message is as it always was, with only what the workflow decided.
            messages.append({"role": "tool", "step": e.step, "tool": p.tool, "status": p.status, **({} if p.status == "denied" else {"value": p.value})})
        elif e.kind is Kind.HUMAN_REPLY:
            messages.append({"role": "human", "step": e.step, **({"rejected": True} if p.rejected else {}), "content": p.content})
    return messages
