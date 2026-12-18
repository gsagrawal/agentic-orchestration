"""When a summary is due, what it is made from, and how the context looks with one."""
import pytest

from agent_executor.context.config import ContextConfig, Summaries
from agent_executor.context.summary import choose_cutoff, material
from agent_executor.context.tokens import ApproxTokenCounter
from agent_executor.context.window import fit
from agent_executor.session_log.context import build_context
from agent_executor.session_log.models import (
    PAYLOAD_MODELS, Entry, InputPayload, Kind, ModelReplyPayload, SummaryPayload, ToolResultPayload, seq_for,
)

C = ApproxTokenCounter()
CFG = Summaries(trigger_fraction=0.8, keep_recent_fraction=0.4)


def entry(step, kind, payload):
    return Entry("acme", "s1", step, kind, 1, payload)


def session(steps, size=100, first="the task"):
    """Entries of a session of `steps` finished steps (0..steps-1): each a model reply and a tool result."""
    entries = [entry(0, Kind.INPUT, InputPayload(messages=[{"content": first}]))]
    for s in range(steps):
        entries.append(entry(s, Kind.MODEL_REPLY, ModelReplyPayload(action={"do": "tool", "tool": "lookup", "args": {"q": "x" * size}})))
        entries.append(entry(s, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"out": "y" * size})))
    return entries


def summary(through, text="what happened", from_step=0):
    return entry(through, Kind.SUMMARY, SummaryPayload(through_step=through, from_step=from_step, text=text, model="m"))


def cost_of(entries, step):
    return sum(C.count(m) for m in build_context(entries, step))


def test_a_summary_has_its_own_place_in_the_log_that_no_step_uses():
    assert seq_for(5, Kind.SUMMARY) == -6 and seq_for(0, Kind.SUMMARY) == -1
    assert all(seq_for(s, k) >= 0 for s in range(3) for k in Kind if k is not Kind.SUMMARY)  # never the number of a step's entry


def test_nothing_is_due_while_the_context_is_well_inside_the_budget():
    entries = session(5)
    assert choose_cutoff(entries, 5, cost_of(entries, 5) * 3, C, CFG) is None


def test_when_the_context_nears_the_budget_everything_but_the_newest_stretch_is_summarised():
    entries = session(30)
    budget = int(cost_of(entries, 30) / 0.85)  # the context is at 85% of the budget: past the trigger
    cutoff = choose_cutoff(entries, 30, budget, C, CFG)
    assert cutoff is not None and 0 < cutoff < 29
    kept = sum(C.count(m) for m in build_context(session(30)[1 + 2 * (cutoff + 1):], None))
    assert kept <= 0.4 * budget + 200  # what stays is about the newest 40% of the budget, so there is room to grow before the next one


def test_the_newest_finished_step_is_never_summarised_whatever_it_costs():
    entries = session(4, size=100)
    assert choose_cutoff(entries, 4, 100, C, CFG) in (None, 0, 1, 2)  # the budget is far too small, yet step 3 stays
    cutoff = choose_cutoff(entries, 4, 100, C, CFG)
    assert cutoff is None or cutoff <= 2


def test_the_choice_is_the_same_every_time_it_is_made_from_the_same_log():
    entries = session(30)
    budget = int(cost_of(entries, 30) / 0.85)
    assert choose_cutoff(entries, 30, budget, C, CFG) == choose_cutoff(list(reversed(entries)), 30, budget, C, CFG)


def test_with_a_summary_the_model_is_shown_the_task_the_summary_and_the_steps_after_it():
    entries = session(10) + [summary(6, "steps went well")]
    ctx = build_context(entries, 10)
    assert ctx[0] == {"role": "user", "content": "the task"}
    assert ctx[1]["summary"] is True and ctx[1]["content"].endswith("steps went well") and ctx[1]["step"] == 6
    assert [m["step"] for m in ctx[2:] if m["role"] == "assistant"] == [7, 8, 9]  # the steps it covers are not shown again
    full = build_context(entries, 10, use_summary=False)
    assert len(full) == 1 + 10 * 2 and not any(m.get("summary") for m in full)  # the conversation itself is still all there


def test_a_summary_is_only_used_by_a_call_that_comes_after_the_steps_it_covers():
    entries = session(10) + [summary(6)]
    assert not any(m.get("summary") for m in build_context(entries, 6))  # a retry of step 6 does not see a summary that includes it
    assert any(m.get("summary") for m in build_context(entries, 7))


def test_the_newest_summary_replaces_the_older_one_it_was_made_from():
    entries = session(20) + [summary(6, "first"), summary(14, "second")]
    summaries = [m for m in build_context(entries, 20) if m.get("summary")]
    assert len(summaries) == 1 and summaries[0]["content"].endswith("second")


def test_the_summary_is_made_from_the_previous_summary_and_the_steps_since_it():
    entries = session(20) + [summary(6, "first")]
    messages, from_step = material(entries, 20, 14)
    assert from_step == 7 and messages[0]["summary"] is True
    assert {m["step"] for m in messages[1:]} == set(range(7, 15))  # nothing the previous summary covers, nothing newer than the cutoff
    fresh, from_step = material(session(20), 20, 9)
    assert from_step == 0 and not any(m["role"] == "user" and m["content"] == "the task" for m in fresh)  # the task is never summarised


def test_a_user_message_sent_during_the_session_is_summarised_with_its_step():
    entries = session(10) + [entry(4, Kind.INPUT, InputPayload(messages=[{"message_id": "m1", "content": "also check B"}]))]
    messages, _ = material(entries, 10, 5)
    assert any(m.get("content") == "also check B" for m in messages)


def test_the_budget_logic_never_drops_the_summary_while_it_drops_old_steps():
    entries = session(10) + [summary(3, "the early part")]
    ctx = build_context(entries, 10)
    fitted = fit(ctx, sum(C.count(m) for m in ctx) // 2, C)
    assert fitted.messages[0]["content"] == "the task" and fitted.messages[1].get("summary") is True and fitted.omitted > 0


def test_a_payload_for_the_summary_kind_is_checked():
    assert PAYLOAD_MODELS[Kind.SUMMARY] is SummaryPayload
    with pytest.raises(ValueError):
        SummaryPayload(through_step=1, from_step=0, text="t")  # which model wrote it is part of the record


def test_the_settings_refuse_a_summary_that_would_not_make_room(tmp_path):
    with pytest.raises(ValueError):
        Summaries(trigger_fraction=0.5, keep_recent_fraction=0.5)
    p = tmp_path / "c.toml"
    p.write_text("[summaries]\ntrigger_fraction = 0.6\nkeep_recent_fraction = 0.7\n")
    with pytest.raises(ValueError):
        ContextConfig.load(p)
    assert ContextConfig.load().summaries.enabled  # the shipped file turns them on


# ---- the builder: a summary must never turn a call that fits into one that fails ----

async def _view(config, steps, size, summarise=lambda req: "short summary"):
    from agent_executor.context.builder import ContextBuilder, ViewRequest
    from agent_executor.session_log.memory import InMemorySessionLog

    log = InMemorySessionLog()
    for e in session(steps, size):
        await log.append(e)
    view = await ContextBuilder(config, log, summarise).view(ViewRequest("acme", "s1", steps, "agent", False), attempt=1)
    return view, log


async def test_a_summary_writer_with_too_small_a_window_does_not_fail_the_agent_call():
    from agent_executor.context.config import ModelLimits

    agent = ModelLimits(window_tokens=20_000, reserve_tokens=0, safety_margin=0)
    writer = ModelLimits(window_tokens=100, reserve_tokens=0, safety_margin=0)  # cannot hold even one step
    config = ContextConfig(default=agent, models={"writer": writer}, summaries=Summaries(model="writer"))
    view, log = await _view(config, steps=30, size=2_000)
    assert view[0]["content"] == "the task"
    assert [e for e in await log.read("acme", "s1", 0) if e.kind == Kind.SUMMARY] == []  # nothing stored


async def test_a_summary_that_would_make_the_context_not_fit_is_not_kept():
    from agent_executor.context.config import ModelLimits

    config = ContextConfig(default=ModelLimits(window_tokens=900, reserve_tokens=0, safety_margin=0), summaries=Summaries())
    view, log = await _view(config, steps=12, size=60, summarise=lambda req: "z" * 20_000)  # a summary larger than the window
    assert sum(C.count(m) for m in view) <= 900
    assert [e for e in await log.read("acme", "s1", 0) if e.kind == Kind.SUMMARY] == []


def test_a_summary_that_leads_the_summary_writers_input_is_pinned_like_the_task():
    msgs = [{"role": "system", "content": "earlier", "summary": True}] + [m for n in range(8) for m in (
        {"role": "assistant", "step": n, "action": {"do": "tool"}}, {"role": "tool", "step": n, "tool": "t", "status": "ok", "value": {"o": "y" * 100}})]
    fitted = fit(msgs, sum(C.count(m) for m in msgs) // 2, C)
    assert fitted.messages[0].get("summary") is True and fitted.omitted > 0


async def test_the_summary_is_checked_as_the_log_will_store_it_scrubbing_can_make_it_larger():
    from agent_executor.context.config import ModelLimits

    config = ContextConfig(default=ModelLimits(window_tokens=900, reserve_tokens=0, safety_margin=0), summaries=Summaries())
    view, log = await _view(config, steps=12, size=60, summarise=lambda req: " ".join(["password=x"] * 180))  # grows when scrubbed
    assert sum(C.count(m) for m in view) <= 900
    assert [e for e in await log.read("acme", "s1", 0) if e.kind == Kind.SUMMARY] == []
