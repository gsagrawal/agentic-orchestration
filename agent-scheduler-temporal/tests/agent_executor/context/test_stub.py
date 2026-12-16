"""Stubs: large, old results are replaced by what the model needs to know and how to read the rest; nothing is cut."""
from agent_executor.context.config import Stubbing
from agent_executor.context.stub import make_stub, read_stored, stub_old_results
from agent_executor.context.tokens import ApproxTokenCounter
from agent_executor.context.window import fit

C = ApproxTokenCounter()
CFG = Stubbing(stub_over_tokens=100, keep_full_steps=2, preview_chars=20, fetch_chars=50)


def result(step, size, tool="lookup", status="ok"):
    return {"role": "tool", "step": step, "tool": tool, "status": status, "value": {"out": "z" * size}}


def test_a_large_result_is_stubbed_only_once_it_is_old():
    msgs = [result(s, 2000) for s in range(6)]
    out, n = stub_old_results(msgs, current_step=6, counter=C, cfg=CFG)  # steps 0..3 are older than the newest 2
    assert n == 4 and [m["value"].get("stub") for m in out] == [True, True, True, True, None, None]
    assert out[4] == msgs[4] and out[5] == msgs[5]  # the newest are shown whole, however large


def test_a_small_result_a_failed_one_and_a_read_result_are_left_alone():
    msgs = [result(0, 10), result(1, 5000, status="error"), result(2, 5000, tool="read_result"), result(3, 5000, status="denied")]
    out, n = stub_old_results(msgs, current_step=20, counter=C, cfg=CFG)
    assert n == 0 and out == msgs


def test_a_stub_says_how_big_it_is_what_it_starts_with_and_how_to_read_it():
    msg = result(7, 2000)
    stub = make_stub(msg, C.count(msg), preview_chars=20)
    assert stub["value"]["stub"] is True and stub["value"]["chars"] == len('{"out": "' + "z" * 2000 + '"}')
    assert stub["value"]["preview"] == '{"out": "zzzzzzzzzzz' and '"step": 7' in stub["value"]["to_read_it"]
    assert (stub["role"], stub["step"], stub["tool"], stub["status"]) == ("tool", 7, "lookup", "ok")  # the message is the same shape


def test_the_same_messages_always_give_the_same_stubs():
    msgs = [result(s, 2000) for s in range(6)]
    assert stub_old_results(msgs, 6, C, CFG) == stub_old_results(msgs, 6, C, CFG)


def test_reading_a_result_returns_it_in_parts_and_says_where_the_next_part_starts():
    value = {"out": "q" * 120}
    first = read_stored(value, 3, 0, 50, 50)
    second = read_stored(value, 3, first["next_offset"], 50, 50)
    third = read_stored(value, 3, second["next_offset"], 50, 50)
    assert first["chars"] == len(first["text"] + second["text"] + third["text"]) and third["next_offset"] is None
    assert (first["text"] + second["text"] + third["text"]).startswith('{"out": "qqq')
    assert len(read_stored(value, 3, 0, 10_000, 50)["text"]) == 50  # one call never returns more than the cap, whatever is asked


def test_a_result_too_big_to_fit_alone_becomes_a_stub_when_the_agent_can_read_it_back():
    msgs = [{"role": "user", "content": "task"}, {"role": "assistant", "step": 0, "action": {"do": "tool"}}, result(0, 20_000)]
    fitted = fit(msgs, 700, C, shrink=lambda m, tokens: make_stub(m, tokens, 20))
    assert fitted.replaced == 1 and fitted.messages[-1]["value"]["stub"] is True
    without = fit(msgs, 700, C)  # no read_result: only a notice, with no way back
    assert without.messages[-1]["value"]["error"].startswith("result too large")


def test_a_failed_result_too_big_to_fit_gets_the_notice_because_read_result_cannot_read_it():
    msgs = [{"role": "user", "content": "task"}, {"role": "assistant", "step": 0, "action": {"do": "tool"}},
            result(0, 20_000, status="error")]
    fitted = fit(msgs, 700, C, shrink=lambda m, tokens: make_stub(m, tokens, 20))
    assert fitted.messages[-1]["value"]["error"].startswith("result too large")


def test_when_even_the_stub_does_not_fit_the_shorter_notice_is_tried_before_giving_up():
    msgs = [{"role": "user", "content": "task"}, {"role": "assistant", "step": 0, "action": {"do": "tool"}}, result(0, 20_000)]
    big = lambda m, tokens: make_stub(m, tokens, 5_000)  # a stub that is itself too large
    fitted = fit(msgs, 700, C, shrink=big)
    assert fitted.messages[-1]["value"]["error"].startswith("result too large")
