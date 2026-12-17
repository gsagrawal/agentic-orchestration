"""Fitting a conversation into a model's budget. Pure: messages in, messages out, no I/O.

The log keeps everything; this only decides what the model is shown for one call, and the same conversation always gives
the same answer (a step that is retried after a crash shows the model what it showed the first time).

What is dropped, in this order of preference:
  1. The oldest messages, a whole step at a time (a model's tool call and its result, or its question and the human's answer,
     are never separated). The first message of the session, the task, is always kept. A marker says how many were dropped,
     so the model knows the history is incomplete.
  2. If the newest step alone does not fit, its largest tool result or human answer is replaced by a short notice that says
     it was too large to show. Nothing is cut in half: a result is shown whole or not at all.
  3. If that is not enough, the call cannot be made: ContextTooLarge.
"""
from collections.abc import Callable
from dataclasses import dataclass

from agent_executor.context.stub import is_stub
from agent_executor.context.tokens import TokenCounter
from agent_executor.session_log.context import Message

OMITTED = ("[{n} earlier messages are not shown here, to fit the context window. The full conversation is kept; "
           "what was done in those steps is not visible to you.]")
TOO_LARGE = "result too large to show here (about {tokens} tokens): ask for less, for example a narrower request"
_SHRINKABLE = ("tool", "human")  # messages a notice can stand in for


class ContextTooLarge(Exception):
    """Even the task and the newest step do not fit the budget, and nothing in them can be replaced by a notice."""


@dataclass(frozen=True)
class Fitted:
    messages: list[Message]
    omitted: int = 0  # messages dropped
    replaced: int = 0  # results replaced by a notice


def _units(messages: list[Message]) -> list[list[Message]]:
    """Messages grouped so that none that belong together are split: everything of one step (the model's action, a system note,
    the tool result or human answer) is one unit, and so are the messages from the user that were delivered together (they sit
    side by side, with no model reply between them): a batch is shown whole or omitted whole, never in part."""
    units: list[list[Message]] = []
    for m in messages:
        last = units[-1][0] if units else None
        same_step = last is not None and last["role"] != "user" and m["role"] != "user" and last.get("step") == m.get("step")
        both_user = last is not None and last["role"] == "user" and m["role"] == "user"
        if same_step or both_user:
            units[-1].append(m)
        else:
            units.append([m])
    return units


def _can_shrink(m: Message) -> bool:
    """A tool result or human answer that has something to replace and is not a stub already. Whether this call replaced it is
    tracked by position in `fit`, never by what the message says: a human's answer may contain any words."""
    return m["role"] in _SHRINKABLE and not is_stub(m) and m.get("value", m.get("content")) is not None


def _notice(m: Message, tokens: int) -> Message:
    """The message with its result replaced by a notice that says how large it was (and no way back to it)."""
    notice = TOO_LARGE.format(tokens=tokens)
    return {**m, "value": {"error": notice}} if m["role"] == "tool" else {**m, "content": notice}


def _total(messages: list[Message], counter: TokenCounter) -> int:
    return sum(counter.count(m) for m in messages)


def fit(messages: list[Message], budget: int, counter: TokenCounter, shrink: Callable[[Message, int], Message] | None = None) -> Fitted:
    """`shrink(message, tokens)` makes the replacement for a result that cannot be shown whole (a stub the model can read the rest
    from); without it the replacement is a notice with no way back."""
    if _total(messages, counter) <= budget:
        return Fitted(messages)
    # Pinned: the task, on its own, and the summary that stands in for the steps after it (it is the only record of them).
    # (A summary can also lead, when there is no task: the input of the model that writes a summary.)
    pinned = 1 if messages and (messages[0]["role"] == "user" or messages[0].get("summary")) else 0
    if pinned and messages[0]["role"] == "user" and len(messages) > 1 and messages[1].get("summary"):
        pinned = 2
    first = messages[:pinned]
    rest = _units(messages[pinned:])
    marker_cost = counter.count({"role": "system", "content": OMITTED.format(n=len(messages))})
    room = budget - _total(first, counter) - marker_cost

    kept: list[list[Message]] = []  # newest first; always at least the newest unit, which is what the model is working on
    used = 0
    for unit in reversed(rest):
        cost = _total(unit, counter)
        if kept and used + cost > room:
            break
        kept.append(unit)
        used += cost
    kept.reverse()
    dropped = rest[: len(rest) - len(kept)]
    omitted = sum(len(u) for u in dropped)

    view = [m for unit in kept for m in unit]
    replaced: set[int] = set()  # positions in `view` already replaced in this call (by a stub or a notice)
    stubbed: set[int] = set()  # of those, the ones replaced by a stub, which can still be cut down to the shorter notice
    while _total(first, counter) + (marker_cost if omitted else 0) + _total(view, counter) > budget:
        candidates = [(counter.count(m), i) for i, m in enumerate(view) if i not in replaced and _can_shrink(m)]
        if candidates:
            tokens, i = max(candidates)
            if shrink is not None and view[i]["role"] == "tool" and view[i].get("status") == "ok":  # only an ok result can be read back
                view[i] = shrink(view[i], tokens)
                stubbed.add(i)
            else:
                view[i] = _notice(view[i], tokens)
            replaced.add(i)
        elif stubbed:  # last resort: the stub is still too big, so say only that the result was too large
            i = max(stubbed, key=lambda j: counter.count(view[j]))
            view[i] = _notice(view[i], view[i]["value"]["about_tokens"])
            stubbed.discard(i)
        else:
            raise ContextTooLarge(f"the task and the newest step need more than the budget of {budget} tokens")

    marker = [{"role": "system", "content": OMITTED.format(n=omitted)}] if omitted else []
    return Fitted(first + marker + view, omitted, len(replaced))
