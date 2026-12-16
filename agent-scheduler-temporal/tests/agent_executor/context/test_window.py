"""Fitting a conversation into a model's budget: what is dropped, what is never dropped, and that it is deterministic."""
import pytest

from agent_executor.context.config import ContextConfig, ModelLimits
from agent_executor.context.tokens import ApproxTokenCounter
from agent_executor.context.window import OMITTED, ContextTooLarge, fit

C = ApproxTokenCounter()


def user(text, **extra):
    return {"role": "user", "content": text, **extra}


def step(n, size=40, result="ok"):
    """One tool step as the context builder makes it: the model's action, then the result."""
    return [{"role": "assistant", "step": n, "action": {"do": "tool", "tool": "lookup", "args": {"q": "x" * size}}},
            {"role": "tool", "step": n, "tool": "lookup", "status": "ok", "value": {"out": result}}]


def conversation(steps, size=40):
    return [user("the task")] + [m for n in range(steps) for m in step(n, size)]


def tokens(messages):
    return sum(C.count(m) for m in messages)


def test_a_conversation_that_fits_is_shown_whole_and_untouched():
    msgs = conversation(3)
    fitted = fit(msgs, tokens(msgs), C)
    assert fitted.messages == msgs and (fitted.omitted, fitted.replaced) == (0, 0)


def test_when_it_does_not_fit_the_oldest_steps_go_first_and_the_model_is_told():
    msgs = conversation(10)
    budget = tokens(msgs) // 2
    fitted = fit(msgs, budget, C)
    assert tokens(fitted.messages) <= budget
    assert fitted.messages[0] == user("the task")  # the task is always kept
    assert fitted.messages[1] == {"role": "system", "content": OMITTED.format(n=fitted.omitted)}
    assert fitted.messages[2:] == msgs[len(msgs) - len(fitted.messages[2:]):]  # what is left is the newest messages, in order
    assert fitted.omitted > 0 and fitted.omitted % 2 == 0  # whole steps: an action is never kept without its result
    assert fitted.messages[-1] == msgs[-1]  # the newest step is what the model is working on


def test_a_tool_call_and_its_result_are_never_separated():
    msgs = conversation(10)
    for budget in range(tokens(msgs) // 4, tokens(msgs), 7):
        kept = fit(msgs, budget, C).messages
        steps = [m for m in kept if m["role"] != "user" and m["role"] != "system"]
        assert [m["role"] for m in steps[::2]] == ["assistant"] * (len(steps) // 2) and [m["role"] for m in steps[1::2]] == ["tool"] * (len(steps) // 2)


def test_a_message_from_the_user_during_the_session_is_dropped_like_any_old_message_but_the_first_never():
    msgs = [user("the task")] + step(0) + [user("also this", message_id="m1")] + step(1) + step(2)
    kept = fit(msgs, tokens(step(2)) + tokens([user("the task")]) + 80, C).messages
    assert kept[0] == user("the task") and user("also this", message_id="m1") not in kept


def test_the_same_conversation_always_gives_the_same_view():
    msgs = conversation(12)
    assert fit(msgs, tokens(msgs) // 3, C) == fit(msgs, tokens(msgs) // 3, C)


def test_a_result_too_big_for_the_window_is_replaced_by_a_notice_not_cut():
    msgs = [user("the task")] + step(0, result="y" * 20_000)
    fitted = fit(msgs, 600, C)
    assert fitted.replaced == 1 and tokens(fitted.messages) <= 600
    assert fitted.messages[-1]["value"]["error"].startswith("result too large to show here")
    assert "y" * 50 not in str(fitted.messages)  # shown whole or not at all


def test_old_steps_are_dropped_before_any_result_is_replaced_and_only_the_largest_is_replaced():
    msgs = [user("the task")] + step(0, result="a" * 800) + step(1, result="b" * 4000)
    fitted = fit(msgs, tokens(msgs) - 600, C)
    assert fitted.omitted == 2 and fitted.replaced == 1  # step 0 went first; the big result of the newest step was still too much
    assert fitted.messages[-2] == msgs[-2]  # the newest step's action is kept as it was
    smaller = fit(msgs, tokens(msgs) - 200, C)  # dropping step 0 is enough: nothing is replaced
    assert smaller.omitted == 2 and smaller.replaced == 0 and smaller.messages[-1] == msgs[-1]


def test_when_the_task_and_the_newest_step_cannot_fit_the_call_is_refused():
    with pytest.raises(ContextTooLarge):
        fit([user("x" * 5000)] + step(0), 100, C)


def test_the_original_messages_are_not_changed():
    msgs = conversation(10)
    copy = [dict(m) for m in msgs]
    fit(msgs, tokens(msgs) // 3, C)
    assert msgs == copy  # the view is a new list: the log's content is never touched


# ---- the budget per model ----

def test_the_budget_is_the_window_less_the_reply_and_the_safety_margin():
    assert ModelLimits(window_tokens=10_000, reserve_tokens=1_000, safety_margin=0.1).budget() == 8_100


def test_a_reserve_that_swallows_the_window_is_refused(tmp_path):
    p = tmp_path / "c.toml"
    p.write_text("[default]\nwindow_tokens = 1000\nreserve_tokens = 1000\n")
    with pytest.raises(ValueError):
        ContextConfig.load(p)


def test_a_model_only_names_what_differs_from_the_default(tmp_path):
    p = tmp_path / "c.toml"
    p.write_text("[default]\nwindow_tokens = 100000\nreserve_tokens = 0\nsafety_margin = 0\n[models.small]\nwindow_tokens = 5000\n")
    config = ContextConfig.load(p)
    assert config.limits_for("small").budget() == 5000 and config.limits_for("anything else").budget() == 100_000


def test_the_shipped_file_loads():
    assert ContextConfig.load().default.budget() > 0


def test_a_human_answer_that_says_result_too_large_can_still_be_replaced():
    messages = [{"role": "user", "content": "task"}, {"role": "assistant", "step": 0, "action": {"do": "ask_human"}},
                {"role": "human", "step": 0, "content": "result too large " + "x" * 20_000}]
    fitted = fit(messages, 600, ApproxTokenCounter())
    assert fitted.replaced == 1 and fitted.messages[-1]["content"].startswith("result too large to show here")


def test_messages_delivered_together_are_shown_whole_or_omitted_whole():
    batch = [user("first of the batch " + "x" * 400, message_id="m1"), user("second of the batch", message_id="m2")]
    msgs = [user("the task")] + step(0) + step(1) + batch
    fitted = fit(msgs, tokens([user("the task")]) + tokens(batch) + 60, C)
    shown = [m for m in fitted.messages if m.get("message_id")]
    assert shown in ([], batch)  # never only the second one
    assert shown == batch  # the newest unit is always kept
