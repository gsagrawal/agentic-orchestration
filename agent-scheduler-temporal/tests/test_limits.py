"""Step 7: the two timers, the step cap, and continue-as-new (Temporal test env, time skipping)."""
import dataclasses

import pytest
from temporalio.client import WorkflowExecutionStatus

from agent_scheduler_temporal.agent import AgentVersion
from agent_scheduler_temporal.models import MessageSignal, SessionInput
from agent_scheduler_temporal.tools import FakeTools
from agent_scheduler_temporal.workflow import AgentSession
from agent_scheduler_temporal.temporal_engine import BACKSTOP_MARGIN_S
from tests.helpers import System, outcome, wait_until


def default_of(field_name: str) -> float:
    return next(f.default for f in dataclasses.fields(AgentVersion) if f.name == field_name)


def tool(name, **args):
    return {"do": "tool", "tool": name, "args": args}


async def start_direct(s, agent: AgentVersion, session_id: str, continue_after_steps: int = 0, **kwargs):
    """Start a workflow with an agent version built in the test (the manager loads from agents.json)."""
    return await s.env.client.start_workflow(
        AgentSession.run, SessionInput(session_id, "acme", agent, "go", continue_after_steps=continue_after_steps),
        id=session_id, task_queue=s.task_queue, **kwargs,
    )


def build(script, **kw) -> AgentVersion:
    base = dict(agent_id="t", version=1, tools=list(FakeTools.SPECS.values()), grants=["read", "write", "code", "email"],
                step_cap=50, script=script)
    return AgentVersion(**{**base, **kw})


# ---------------------------------------------------------------- waiting expiry

async def test_waiting_session_expires_on_the_waiting_timer(env, tmp_path):
    async with System(env, tmp_path, "q-s7-a") as s:
        sid = await s.start_direct("asker")  # waits for a human, wait_expiry_s = 3600, nobody replies
        await wait_until(lambda: s._is(sid, 0))
        await s.skip(1801)  # past the 1800 s waiting expiry
        result = await outcome(s.handle(sid))
        assert result.status == "expired"
        assert s.notifier.expired() == [sid]
        assert [m["role"] for m in result.history] == ["user", "assistant"]  # it never went on


async def test_waiting_sessions_hold_no_worker(env, tmp_path):
    # One activity slot. If a waiting session held a worker slot, a second session could not run.
    async with System(env, tmp_path, "q-s7-b", worker_options={"max_concurrent_activities": 1}) as s:
        waiting = [await s.start_direct("asker") for _ in range(3)]
        for sid in waiting:
            await wait_until(lambda sid=sid: s._is(sid, 0))  # open_step is set before request_human ends,
            await wait_until(lambda sid=sid: s.idle(sid))  # so wait for the notification activity to drain
        busy = await s.start_direct("mailer")
        assert (await s.handle(busy).result()).status == "finished"  # ran while three sessions waited
        for sid in waiting:  # leave nothing running: orphans would stall time skipping in later tests
            await s.stop_direct(sid)
            assert (await s.handle(sid).result()).status == "stopped"


# ---------------------------------------------------------------- active-run limit

async def test_a_multi_day_human_wait_works_with_the_default_timers(env, tmp_path):
    async with System(env, tmp_path, "q-s7-h") as s:
        sid = await s.start_direct("patient")  # no explicit timers: the defaults
        await wait_until(lambda: s._is(sid, 0))
        await s.skip(2 * 24 * 3600)  # two days with nobody answering
        assert (await s.handle(sid).describe()).status == WorkflowExecutionStatus.RUNNING
        await s.reply_direct(sid, 0, "yes")
        assert (await s.handle(sid).result()).status == "finished"


async def test_a_wait_still_expires_at_the_default_waiting_timer_not_the_lifetime_limit(env, tmp_path):
    async with System(env, tmp_path, "q-s7-i") as s:
        sid = await s.start_direct("patient")
        await wait_until(lambda: s._is(sid, 0))
        await s.skip(default_of('wait_expiry_s') + 1)  # past the default waiting timer
        assert (await s.handle(sid).result()).status == "expired"  # not TIMED_OUT


def test_the_default_timers_leave_room_for_a_multi_day_wait():
    assert default_of('wait_expiry_s') >= 2 * 24 * 3600
    assert default_of('active_limit_s') > default_of('wait_expiry_s')


@pytest.mark.parametrize("wait,limit", [(3600.0, 3600.0), (7200.0, 3600.0)])
def test_a_waiting_timer_that_cannot_fit_inside_the_lifetime_limit_is_refused(wait, limit):
    with pytest.raises(ValueError, match="wait_expiry_s"):
        build([{"do": "finish"}], wait_expiry_s=wait, active_limit_s=limit)


async def test_the_lifetime_limit_stops_a_session_that_keeps_waiting_even_if_no_single_wait_expired(env, tmp_path):
    async with System(env, tmp_path, "q-s7-c") as s:
        sid = await s.start_direct("asker-twice")  # each wait may last 3000 s; the whole session may last 3600 s
        await wait_until(lambda: s._is(sid, 0))
        await s.skip(2000)
        await s.reply_direct(sid, 0, "one")
        await wait_until(lambda: s._is(sid, 1))
        await s.skip(2000)  # 4000 s since the start: past the limit, but this wait (2000 s old) has not expired
        result = await outcome(s.handle(sid))
        assert result.status == "timed_out"  # a result, not a failure: the workflow ended itself
        assert s.notifier.expired() == []  # it was the limit, not the waiting timer
        assert (await s.handle(sid).describe()).status == WorkflowExecutionStatus.COMPLETED


async def test_the_sandbox_is_stopped_when_the_limit_hits_during_a_human_wait(env, tmp_path):
    async with System(env, tmp_path, "q-s7-j") as s:
        sid = await s.start_direct("coder-asker")  # waits, runs code (needs a sandbox), waits again; limit 3600 s
        await wait_until(lambda: s._is(sid, 0))
        await s.skip(2000)
        await s.reply_direct(sid, 0, "go")
        await wait_until(lambda: s._is(sid, 2))  # the code ran; now waiting for the second answer
        assert s.sandbox.live_sessions() == [sid]  # the sandbox exists while it waits
        await s.skip(1601)  # 3601 s since the start: past the limit (this wait is 1601 s old, under its 3000 s timer)
        result = await outcome(s.handle(sid))
        assert result.status == "timed_out"
        assert s.sandbox.live_sessions() == []  # stopped by the workflow's own cleanup
        assert s.sandbox.calls(sid)[-1] == ("stop", False)


async def test_a_wait_is_capped_at_the_time_left_so_the_limit_wins_over_the_waiting_timer(env, tmp_path):
    async with System(env, tmp_path, "q-s7-k") as s:
        sid = await s.start_direct("asker-twice")  # waits up to 3000 s per question, 3600 s in all
        await wait_until(lambda: s._is(sid, 0))
        await s.skip(2000)
        await s.reply_direct(sid, 0, "one")
        await wait_until(lambda: s._is(sid, 1))  # 1600 s left, less than the 3000 s waiting timer
        await s.skip(1601)  # the cap fires at 1600 s, long before the 3000 s timer would
        assert (await s.handle(sid).result()).status == "timed_out"


async def test_the_execution_timeout_is_set_longer_than_the_limit_as_a_backstop(env, tmp_path):
    s = System(env, tmp_path, "q-s7-l")  # no worker is needed to look at how the workflow was started
    sid = await s.start_direct("asker-twice")  # limit 3600 s
    config = (await s.handle(sid).describe()).raw_description.execution_config
    assert config.workflow_execution_timeout.seconds == 3600 + BACKSTOP_MARGIN_S


async def test_an_active_runaway_session_stops_itself_at_a_step_boundary_when_the_limit_passes(env, tmp_path):
    # Each tool call takes real time (0.5 s), so the session is busy, not waiting, when the 5 s limit passes.
    async with System(env, tmp_path, "q-s7-d", tool_delay_s=0.5) as s:
        sid = await s.start_direct("runaway")  # loops forever; limit 5 s
        result = await outcome(s.handle(sid))
        assert result.status == "timed_out"
        assert 2 <= result.steps < 1000  # it ran for a while, then stopped itself, long before its step cap


async def test_the_deadline_is_not_reset_by_continue_as_new(env, tmp_path):
    async with System(env, tmp_path, "q-s7-m", tool_delay_s=0.3) as s:
        agent = build([tool("lookup")], loop=True, step_cap=10**6, wait_expiry_s=1, active_limit_s=5)
        handle = await start_direct(s, agent, "can-deadline", continue_after_steps=3)
        result = await outcome(handle)
        assert result.status == "timed_out"
        assert result.continued >= 1  # it did continue as new, and the limit still counted from the first start


# ---------------------------------------------------------------- continue-as-new

async def test_continue_as_new_carries_history_and_keeps_each_step_exactly_once(env, tmp_path):
    script = [tool("lookup", n=i) for i in range(8)] + [{"do": "finish"}]
    async with System(env, tmp_path, "q-s7-e") as s:
        handle = await start_direct(s, build(script), "can-1", continue_after_steps=3)
        result = await outcome(handle)  # follows the chain of runs
        assert result.status == "finished"
        assert result.continued == 2  # steps 0-2, 3-5, 6-7
        assert [m["step"] for m in result.history if m["role"] == "tool"] == list(range(8))  # history carried whole
        assert [s_.step for s_ in s.model.seen] == list(range(9))  # no step asked of the model twice
        assert [s.tools.ledger.count(f"can-1:{i}") for i in range(8)] == [1] * 8
        assert (result.counters.model_calls, result.counters.tool_calls) == (9, 8)  # carried across both hops


async def test_continue_as_new_keeps_the_sandbox_and_the_message_dedupe(env, tmp_path):
    script = [tool("run_code", n=i) for i in range(6)] + [{"do": "finish"}]
    async with System(env, tmp_path, "q-s7-f", tool_delay_s=0.4) as s:
        handle = await start_direct(s, build(script), "can-2", continue_after_steps=2)
        await handle.signal(AgentSession.message, MessageSignal("m1", "hi"))
        await wait_until(lambda: s.tools.state("can-2:3") != "none")  # now in a later run
        await handle.signal(AgentSession.message, MessageSignal("m1", "hi again"))
        result = await outcome(handle)
        assert result.continued >= 2
        assert [m["content"] for m in result.history if m.get("message_id") == "m1"] == ["hi"]  # dropped after CAN
        # One sandbox for the whole session: created once, stopped once, at the very end.
        assert s.sandbox.calls("can-2").count(("stop", False)) == 1
        assert s.sandbox.calls("can-2").count(("ensure", True)) == 1
        assert not any(m["role"] == "system" for m in result.history)  # never "recreated"


async def test_a_message_signalled_with_the_start_is_not_forgotten_by_the_dedupe(env, tmp_path):
    """Signal-with-start: the message handler runs before run() begins. The dedupe set it fills must
    survive, so the same message id sent again is still dropped."""
    script = [tool("run_code", n=i) for i in range(3)] + [{"do": "finish"}]
    async with System(env, tmp_path, "q-s7-g", tool_delay_s=0.4) as s:
        handle = await s.env.client.start_workflow(
            AgentSession.run, SessionInput("sws-1", "acme", build(script), "go"), id="sws-1", task_queue=s.task_queue,
            start_signal="message", start_signal_args=[MessageSignal("m1", "first")],
        )
        await wait_until(lambda: s.tools.state("sws-1:0") != "none")
        await handle.signal(AgentSession.message, MessageSignal("m1", "again"))
        result = await outcome(handle)
        assert [m["content"] for m in result.history if m.get("message_id") == "m1"] == ["first"]
