"""Summaries: when to make one, and what it is made from. Pure: entries in, decisions out, no I/O and no model call.

The rule. When what the model would be shown reaches `trigger_fraction` of its budget, every step older than the newest
`keep_recent_fraction` of the budget is summarised in one go. A summary stands in for all the steps up to its own (it is made
from the previous summary and the steps since), so there is only ever one in the context. The task (the session's first
message) is never summarised, and the newest finished step never is either: the model is in the middle of it.

The step a summary ends at is worked out from the log alone, so a step that is retried after a crash chooses the same one and
finds the summary the first attempt stored, instead of paying for a second summary."""
from collections.abc import Callable
from dataclasses import dataclass

from agent_executor.context.config import Summaries
from agent_executor.context.tokens import TokenCounter
from agent_executor.session_log.context import Message, build_context, latest_summary, summary_message
from agent_executor.session_log.models import Entry, Kind

INSTRUCTION = (
    "Summarise the conversation below so that the work can go on from your summary alone. Keep: the task and any change to it, "
    "decisions made and why, facts learned, exact identifiers, names, paths and numbers, what was tried and failed, and what "
    "is still to do. Leave out pleasantries and repeated detail. At most {tokens} tokens.")


@dataclass
class SummaryRequest:
    """What a summary is made from, handed to the model that writes it. Built and used inside one activity: not a Temporal payload."""

    session_id: str
    model: str  # the model that writes it
    messages: list[Message]
    instruction: str
    max_tokens: int


def _by_step(entries: list[Entry]) -> dict[int, list[Entry]]:
    steps: dict[int, list[Entry]] = {}
    for e in entries:
        if e.kind is not Kind.SUMMARY:
            steps.setdefault(e.step, []).append(e)
    return steps


def _messages(step_entries: list[Entry]) -> list[Message]:
    """One step's messages in full. Step 0's first message is the task, which is never summarised, so it is not part of the step."""
    messages = build_context(step_entries, use_summary=False)
    if step_entries and step_entries[0].step == 0 and messages and messages[0]["role"] == "user":
        messages = messages[1:]
    return messages


def choose_cutoff(
    entries: list[Entry], current_step: int, budget: int, counter: TokenCounter, cfg: Summaries,
    view_of: Callable[[list[Message]], list[Message]] = lambda messages: messages,
) -> int | None:
    """The last step the next summary should cover, or None if none is due. `view_of` turns a step's messages into what the model
    would be shown of them (with stubs, for an agent that can read results back), so the sizes are those of the real context."""
    previous = latest_summary(entries, current_step)
    covered = previous.payload.through_step if previous else -1
    steps = _by_step(entries)
    first = next((e for e in steps.get(0, []) if e.kind is Kind.INPUT), None)
    pinned = [{"role": "user", **first.payload.messages[0]}] if first else []
    if previous:
        pinned.append(summary_message(previous))
    cost = {s: sum(counter.count(m) for m in view_of(_messages(steps[s]))) for s in steps if covered < s <= current_step}
    # Of the step being prepared only the messages that arrived before it count (its own reply is not written yet).
    arrived = [e for e in steps.get(current_step, []) if e.kind is Kind.INPUT]
    cost[current_step] = sum(counter.count(m) for m in view_of(_messages(arrived))) if arrived else 0
    total = sum(counter.count(m) for m in pinned) + sum(cost.values())
    if total <= cfg.trigger_fraction * budget:
        return None
    newest_finished = current_step - 1
    tail = cost[current_step]
    lowest_kept = newest_finished + 1  # nothing kept yet; the newest finished step is added below whatever it costs
    for s in range(newest_finished, covered, -1):
        if s < newest_finished and tail + cost.get(s, 0) > cfg.keep_recent_fraction * budget:
            break
        tail += cost.get(s, 0)
        lowest_kept = s
    cutoff = lowest_kept - 1
    return cutoff if cutoff > covered else None  # at least one step that no summary covers yet


def material(entries: list[Entry], current_step: int, cutoff: int) -> tuple[list[Message], int]:
    """What the summary is made from: the previous summary and every step after it, up to the cutoff. Returns the messages and the
    first step summarised afresh."""
    previous = latest_summary(entries, current_step)
    covered = previous.payload.through_step if previous else -1
    steps = _by_step(entries)
    messages = [summary_message(previous)] if previous else []
    for s in sorted(steps):
        if covered < s <= cutoff:
            messages.extend(_messages(steps[s]))
    return messages, covered + 1
