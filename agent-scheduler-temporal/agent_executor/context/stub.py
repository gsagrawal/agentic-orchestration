"""Stubs: a large result replaced, in what the model is shown, by its size, its start and how to read the rest.

The session log keeps every result in full. For an agent that holds the `read_result` tool, a result that is both large and old
is shown as a stub, and the agent can ask for it (or a part of it) with `read_result`. Nothing is lost, nothing is cut: the model
sees a result whole, or a stub that says exactly what it is not seeing. A stub is built only from the message, so the same
conversation always gives the same view."""
import json

from pydantic import BaseModel, ConfigDict, Field, StrictInt

from agent_executor.context.config import Stubbing
from agent_executor.context.tokens import TokenCounter
from agent_executor.session_log.context import Message

READ_RESULT = "read_result"


class ReadResultArgs(BaseModel):
    """The arguments of `read_result`: which step's result, and where in it to start reading (and, optionally, how much)."""

    model_config = ConfigDict(extra="ignore")

    step: StrictInt = Field(ge=0)
    offset: StrictInt = Field(default=0, ge=0)
    limit: StrictInt | None = Field(default=None, ge=0)  # none: as much as one call may return


def _text(value) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def is_stub(message: Message) -> bool:
    return isinstance(message.get("value"), dict) and message["value"].get("stub") is True


def make_stub(message: Message, tokens: int, preview_chars: int) -> Message:
    text = _text(message.get("value"))
    return {**message, "value": {
        "stub": True,
        "about_tokens": tokens,
        "chars": len(text),
        "preview": text[:preview_chars],
        "to_read_it": f'call {READ_RESULT} with {{"step": {message["step"]}}} (add "offset" to read on from where a call stopped)',
    }}


def stub_old_results(messages: list[Message], current_step: int, counter: TokenCounter, cfg: Stubbing) -> tuple[list[Message], int]:
    """Replaces each tool result that is large and old. Returns the new list and how many were replaced."""
    out, stubbed = [], 0
    for m in messages:
        if (m["role"] == "tool" and m.get("status") == "ok" and not is_stub(m) and m.get("tool") != READ_RESULT
                and m["step"] < current_step - cfg.keep_full_steps):
            tokens = counter.count(m)
            if tokens > cfg.stub_over_tokens:
                m, stubbed = make_stub(m, tokens, cfg.preview_chars), stubbed + 1
        out.append(m)
    return out, stubbed


def read_stored(value, step: int, offset: int, limit: int | None, max_chars: int) -> dict:
    """The answer of one read_result call: a part of the stored result's text, and where the next part starts."""
    text = _text(value)
    limit = max(1, min(max_chars if limit is None else limit, max_chars))
    part = text[offset: offset + limit]
    end = offset + len(part)
    return {"step": step, "chars": len(text), "offset": offset, "text": part, "next_offset": end if end < len(text) else None}
