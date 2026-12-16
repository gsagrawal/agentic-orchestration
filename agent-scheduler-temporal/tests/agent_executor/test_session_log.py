"""The executor writes the session log at each state change, and a retry reuses what an earlier attempt stored."""
import dataclasses
import json
import uuid
from datetime import datetime, timezone

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment
from temporalio.worker import Worker

from agent_executor.activities import Activities
from agent_executor.models import ModelRequest, SessionEnd, ToolCall
from agent_executor.workflow import AgentSession
from fakes.sandbox import FakeSandboxController
from fakes.scripted_model import ScriptedModel
from agent_executor.session_log.memory import InMemorySessionLog
from agent_executor.session_log.models import (
    Entry, HumanReplyPayload, InputPayload, Kind, ModelReplyPayload, ToolRequestPayload, ToolResultPayload, seq_for,
)
from shared.contract import TASK_QUEUE, SessionInput
from tests.agent_executor.test_workflow import agent, tool
from tests.helpers import outcome
from tool_service.service import ToolService


@pytest.fixture
def log():
    return InMemorySessionLog()


@pytest.fixture
def acts(tmp_path, log):
    model = ScriptedModel(record=True)
    return Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), model=model, session_log=log)


def on_attempt(n):
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, attempt=n)
    return env


def model_request(step=0, script=None):
    return ModelRequest("s1", step, [], script or [tool("lookup", k="a")], False, "acme")


async def test_a_whole_session_leaves_its_messages_and_three_entries_per_tool_step(env, tmp_path, log):
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), session_log=log)
    script = [tool("lookup", k="a"), tool("run_code", cmd="ls"), {"do": "finish"}]
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script), "hi"),
            id=session_id, task_queue=TASK_QUEUE + session_id)
        assert (await outcome(handle)).status == "finished"
    kinds = [(e.step, e.kind) for e in await log.read("acme", session_id)]
    assert kinds == [
        (0, Kind.MODEL_REPLY), (0, Kind.TOOL_REQUEST), (0, Kind.TOOL_RESULT), (0, Kind.INPUT),  # the first message, before the first call
        (1, Kind.MODEL_REPLY), (1, Kind.TOOL_REQUEST), (1, Kind.TOOL_RESULT),
        (2, Kind.MODEL_REPLY),  # the step where the agent finishes: a reply and no tool
    ]
    assert await log.read("globex", session_id) == []
    assert ("acme", session_id) in log.ended  # the retention clock was started


async def test_a_retry_does_not_call_the_model_again(acts, log):
    first = await on_attempt(1).run(acts.call_model, model_request())
    assert len(acts._model.seen) == 1
    # The worker died after the entry was written but before Temporal heard: attempt 2 reads it back.
    assert await on_attempt(2).run(acts.call_model, model_request()) == first
    assert len(acts._model.seen) == 1


async def test_the_model_reply_is_written_before_any_tool_runs(acts, log):
    await on_attempt(1).run(acts.call_model, model_request())
    assert [e.kind for e in await log.read("acme", "s1")] == [Kind.MODEL_REPLY]


async def test_a_tool_call_writes_its_request_before_the_effect_and_its_result_after(acts, log):
    seen_before_effect = []
    real = acts._tools.execute

    def spy(*args, **kwargs):  # runs in a thread, so it looks at the fake's entries directly instead of awaiting it
        seen_before_effect.extend(e.kind for (t, sid, _), e in log._entries.items() if (t, sid) == ("acme", "s1"))
        return real(*args, **kwargs)

    acts._tools.execute = spy
    result = await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme"))
    assert seen_before_effect == [Kind.TOOL_REQUEST]
    stored = await log.get("acme", "s1", 0, Kind.TOOL_RESULT)
    assert {"status": stored.payload.status, "value": stored.payload.value} == result and result["status"] == "ok"
    assert stored.payload.tool == "set_value"
    assert (await log.get("acme", "s1", 0, Kind.TOOL_REQUEST)).payload.args == {"k": "a", "v": "1"}


async def test_the_workflow_gets_the_real_result_and_the_log_the_scrubbed_one(acts, log):
    from tool_service.service import ToolResult

    acts._tools.execute = lambda *a, **k: ToolResult("ok", {"out": "api_key=hunter22hunter"})
    result = await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "lookup", {}, "acme"))
    assert result["value"] == {"out": "api_key=hunter22hunter"}  # the agent sees what the tool returned, log on or off
    assert "hunter22hunter" not in str((await log.get("acme", "s1", 0, Kind.TOOL_RESULT)).payload)


async def test_a_log_failure_after_the_effect_fails_the_call_so_that_it_is_retried_and_the_effect_happens_once(acts, log):
    # The model's next context is read from the result entry, so a result that is not in the log must not be reported as done.
    real = log.append
    down = [True]

    async def flaky(entry):
        if entry.kind is Kind.TOOL_RESULT and down[0]:
            raise RuntimeError("the session log database dropped the connection")
        return await real(entry)

    log.append = flaky
    call = ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme")
    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.run_tool, call)
    assert e.value.type == "SessionLogDown" and not e.value.non_retryable
    down[0] = False
    result = await on_attempt(2).run(acts.run_tool, call)  # the tool service gives the stored result back; only the entry is written
    assert result["status"] == "ok" and (await log.get("acme", "s1", 0, Kind.TOOL_RESULT)).payload.status == "ok"
    assert acts._tools.ledger.count("s1:0") == 1


async def test_a_log_failure_before_the_effect_fails_the_call_before_anything_happens(acts, log):
    async def down(entry):
        raise RuntimeError("down")

    log.append = down
    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme"))
    assert e.value.type == "SessionLogUnavailable" and not e.value.non_retryable  # retried, then the workflow reads the type
    assert acts._tools.ledger.count("s1:0") == 0


async def test_when_the_log_stays_down_the_model_is_told_the_call_was_not_made_not_outcome_unknown(env, tmp_path, log):
    real_append = log.append

    async def down_for_requests(entry):
        if entry.kind is Kind.TOOL_REQUEST:
            raise RuntimeError("down")
        return await real_append(entry)

    log.append = down_for_requests
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    tools = ToolService(str(tmp_path / "t.db"))
    acts = Activities(tools, FakeSandboxController(str(tmp_path / "s.db")), session_log=log)
    script = [tool("send_email", to="x"), {"do": "finish"}]  # not idempotent: "outcome unknown" would be the wrong answer
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script), "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
        result = await outcome(handle)
    [reply] = [h for h in result.history if h["role"] == "tool"]
    assert reply["status"] == "error" and "was not made" in reply["value"]["error"]
    assert tools.ledger.counts() == {}


async def _session_with_the_log_down(env, tmp_path, log, down="append", **agent_settings):
    """A session whose log fails every write (down="append") or every read (down="read"). Returns the worker, the start call and the
    list the failures are counted in."""
    failures = []

    async def fail(*args, **kwargs):
        failures.append(1)
        raise RuntimeError("the session log is down")

    setattr(log, down, fail)
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), session_log=log)
    worker = Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all)
    version = dataclasses.replace(agent([{"do": "finish"}]), wait_expiry_s=10, **agent_settings)
    start = env.client.start_workflow(
        AgentSession.run, SessionInput(session_id, "acme", version, "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
    return worker, start, failures


async def _stop_once_the_log_has_failed(handle, failures, limit_s):
    """Sends stop only after the activity has failed at least once, so stop arrives while the retries are what the session waits
    for, and checks that the session ended long before its active-run limit would have ended it."""
    from tests.helpers import wait_until

    await wait_until(lambda: len(failures) >= 1)
    await handle.signal(AgentSession.stop)
    assert (await handle.result()).status == "stopped"
    described = await handle.describe()
    assert (described.close_time - described.start_time).total_seconds() < limit_s / 2


async def test_a_stop_ends_a_session_that_is_waiting_to_write_to_a_log_that_is_down(env, tmp_path, log):
    worker, start, failures = await _session_with_the_log_down(env, tmp_path, log, active_limit_s=3000)
    async with worker:
        await _stop_once_the_log_has_failed(await start, failures, 3000)


async def test_a_stop_ends_a_session_whose_model_call_cannot_read_its_context_from_a_log_that_is_down(env, tmp_path, log):
    await log.append(Entry("acme", "s1", 0, Kind.INPUT, 1, InputPayload(messages=[{"content": "hi"}])))  # (so the first write is not what waits)
    worker, start, failures = await _session_with_the_log_down(env, tmp_path, log, down="read", active_limit_s=3000)
    async with worker:
        await _stop_once_the_log_has_failed(await start, failures, 3000)


async def test_the_active_run_limit_ends_a_session_that_is_waiting_for_a_log_that_is_down(env, tmp_path, log):
    worker, start, _ = await _session_with_the_log_down(env, tmp_path, log, active_limit_s=30)
    async with worker:
        handle = await start
        assert (await handle.result()).status == "timed_out"


async def test_a_retry_after_a_finished_tool_call_returns_the_same_result_without_a_second_effect(acts, log):
    call = ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme")
    first = await on_attempt(1).run(acts.run_tool, call)
    assert await on_attempt(2).run(acts.run_tool, call) == first  # the tool service's key gives the recorded result back
    assert acts._tools.ledger.count("s1:0") == 1
    assert [e.kind for e in await log.read("acme", "s1")] == [Kind.TOOL_REQUEST, Kind.TOOL_RESULT]  # and no second pair of entries


async def test_a_replaced_worker_is_stopped_with_a_non_retryable_error(acts, log):
    await log.append(Entry("acme", "s1", 0, Kind.TOOL_REQUEST, 3, ToolRequestPayload(tool="x", args={}, key="s1:0")))  # a newer attempt got here
    with pytest.raises(ApplicationError) as e:
        await on_attempt(2).run(acts.run_tool, ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme"))
    assert e.value.type == "StaleAttempt" and e.value.non_retryable


async def test_a_call_with_no_tenant_fails_for_good_because_the_context_cannot_be_read(acts, log):
    for activity, arg in ((acts.call_model, ModelRequest("s1", 0, [], [tool("lookup")], False)), (acts.run_tool, ToolCall("s1", 0, "lookup", {}, ""))):
        with pytest.raises(ApplicationError) as e:
            await on_attempt(1).run(activity, arg)
        assert e.value.type == "BadId" and e.value.non_retryable
    assert log.read_any_tenant("s1") == []


async def test_without_a_session_log_of_its_own_the_executor_keeps_one_in_memory(tmp_path):
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")))
    assert (await on_attempt(1).run(acts.call_model, model_request()))["do"] == "tool"
    assert [e.kind for e in await acts.log.read("acme", "s1")] == [Kind.MODEL_REPLY]
    await on_attempt(1).run(acts.close_session_log, SessionEnd("s1", "acme"))


# ---- the model's context is read from the log ----

def seen_by_the_model(acts, step):
    return [r for r in acts._model.seen if r.step == step][-1].history


def put(tenant, session, step, kind, payload):
    return Entry(tenant, session, step, kind, 1, payload)


async def test_the_model_is_shown_what_the_log_holds_and_the_workflow_sends_no_history(acts, log):
    await log.append(put("acme", "s1", 0, Kind.INPUT, InputPayload(messages=[{"content": "hi"}])))
    await on_attempt(1).run(acts.call_model, model_request(0))
    assert seen_by_the_model(acts, 0) == [{"role": "user", "content": "hi"}]
    await log.append(put("acme", "s1", 0, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"v": 1})))
    await log.append(put("acme", "s1", 1, Kind.INPUT, InputPayload(messages=[{"message_id": "m1", "content": "and this"}])))
    await on_attempt(1).run(acts.call_model, model_request(1))
    assert seen_by_the_model(acts, 1) == [
        {"role": "user", "content": "hi"}, {"role": "assistant", "step": 0, "action": tool("lookup", k="a")},
        {"role": "tool", "step": 0, "tool": "lookup", "status": "ok", "value": {"v": 1}},
        {"role": "user", "message_id": "m1", "content": "and this"}]


async def test_a_session_never_reads_another_tenants_conversation(acts, log):
    await log.append(put("globex", "s1", 0, Kind.INPUT, InputPayload(messages=[{"content": "globex secret plan"}])))
    await on_attempt(1).run(acts.call_model, model_request(0))
    assert "globex" not in str(seen_by_the_model(acts, 0))


async def test_the_model_is_shown_the_scrubbed_result_not_what_the_tool_printed(acts, log):
    from tool_service.service import ToolResult

    acts._tools.execute = lambda *a, **k: ToolResult("ok", {"out": "api_key=hunter22hunter"})
    result = await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "lookup", {}, "acme"))
    assert result["value"] == {"out": "api_key=hunter22hunter"}  # the workflow still gets what the tool returned ...
    await on_attempt(1).run(acts.call_model, model_request(1))
    assert "hunter22hunter" not in str(seen_by_the_model(acts, 1))  # ... but the model's context comes from the log: credentials never enter it


async def test_a_users_own_message_and_a_humans_answer_are_not_scrubbed(acts, log):
    await log.append(put("acme", "s1", 0, Kind.INPUT, InputPayload(messages=[{"content": "the password is hunter22hunter"}])))
    await log.append(put("acme", "s1", 1, Kind.HUMAN_REPLY, HumanReplyPayload(content="use api_key=abc12345")))
    assert "hunter22hunter" in str((await log.get("acme", "s1", 0, Kind.INPUT)).payload)
    assert "abc12345" in str((await log.get("acme", "s1", 1, Kind.HUMAN_REPLY)).payload)


async def test_a_retry_after_the_reply_was_written_is_not_shown_its_own_reply(acts, log):
    await on_attempt(1).run(acts.call_model, model_request(0))
    await on_attempt(2).run(acts.call_model, model_request(0))  # reads the stored reply; the model is not called again
    assert len(acts._model.seen) == 1
    await log.append(put("acme", "s1", 1, Kind.INPUT, InputPayload(messages=[{"content": "next"}])))
    await on_attempt(1).run(acts.call_model, model_request(1))
    await on_attempt(2).run(acts.call_model, model_request(1))
    assert [m["role"] for m in seen_by_the_model(acts, 1)] == ["assistant", "user"]


async def test_the_workflow_writes_what_it_decided_and_a_retry_changes_nothing(acts, log):
    from agent_executor.models import LogEvent

    ev = LogEvent("s1", "acme", 3, Kind.TOOL_RESULT, {"tool": "send_email", "status": "denied"})
    first = await on_attempt(1).run(acts.record_event, ev)
    assert first["status"] == "denied" and first["tool"] == "send_email"
    again = LogEvent("s1", "acme", 3, Kind.TOOL_RESULT, {"tool": "send_email", "status": "error"})  # a retry never differs; if it did, the first wins
    assert (await on_attempt(2).run(acts.record_event, again))["status"] == "denied"


async def test_a_result_the_tool_activity_wrote_wins_over_the_workflows_fallback_even_from_a_later_attempt(acts, log):
    from agent_executor.models import LogEvent

    await on_attempt(5).run(acts.run_tool, ToolCall("s1", 0, "lookup", {"k": "a"}, "acme"))  # ran, and wrote its result at attempt 5
    guess = LogEvent("s1", "acme", 0, Kind.TOOL_RESULT, {"tool": "lookup", "status": "error", "value": {"error": "not run"}})
    stored = await on_attempt(1).run(acts.record_event, guess)  # the workflow gave up and records its guess: not a stale-attempt failure
    assert stored["status"] == "ok"


async def test_a_result_only_the_tool_service_holds_is_what_the_fallback_records(acts, log):
    from agent_executor.models import LogEvent

    held = acts._tools.execute("s1:0", 1, "lookup", {"k": "a"})  # the tool ran and stored its result, but the log write never happened
    guess = LogEvent("s1", "acme", 0, Kind.TOOL_RESULT, {"tool": "lookup", "status": "error", "value": {"error": "not run"}})
    stored = await on_attempt(1).run(acts.record_event, guess)
    assert stored["status"] == "ok" and stored["value"] == held.value
    assert (await log.get("acme", "s1", 0, Kind.TOOL_RESULT)).payload.status == "ok"


async def test_a_tool_thread_that_finishes_after_the_fallback_cannot_store_a_success_the_log_has_denied(acts, log):
    from agent_executor.models import LogEvent
    from tool_service.service import StaleAttempt

    started = acts._tools._begin("s1:0", 3, acts._tools._specs["set_value"])  # an attempt got as far as the effect and is still running
    assert started[0] == "run"
    guess = LogEvent("s1", "acme", 0, Kind.TOOL_RESULT, {"tool": "set_value", "status": "error", "value": {"error": "not run"}})
    assert (await on_attempt(1).run(acts.record_event, guess))["status"] == "error"  # nothing stored yet: the guess becomes final
    with pytest.raises(StaleAttempt):  # ...so the late attempt is turned away when it tries to store its result
        acts._tools.execute("s1:0", 3, "set_value", {"k": "a", "v": "1"})
    assert acts._tools.state("s1:0") == "started" and (await log.get("acme", "s1", 0, Kind.TOOL_RESULT)).payload.status == "error"


async def test_a_fallback_for_a_call_the_tool_service_never_saw_is_recorded_as_given(acts, log):
    from agent_executor.models import LogEvent

    guess = LogEvent("s1", "acme", 0, Kind.TOOL_RESULT, {"tool": "lookup", "status": "error", "value": {"error": "not run"}})
    assert (await on_attempt(1).run(acts.record_event, guess))["status"] == "error"


async def test_losing_the_append_to_the_tool_activity_returns_what_it_wrote_not_a_failure(acts, log):
    from agent_executor.models import LogEvent

    real_get, calls = log.get, []

    async def get_then_lose_the_race(tenant, session, step, kind):
        found = await real_get(tenant, session, step, kind)
        if not calls:  # the first read finds nothing; before the append, the tool activity (attempt 5) writes the result
            calls.append(1)
            await log.append(Entry("acme", "s1", 0, Kind.TOOL_RESULT, 5, ToolResultPayload(status="ok", value={"r": 1}, tool="lookup")))
        return found

    log.get = get_then_lose_the_race
    guess = LogEvent("s1", "acme", 0, Kind.TOOL_RESULT, {"tool": "lookup", "status": "error", "value": {"error": "not run"}})
    assert (await on_attempt(1).run(acts.record_event, guess))["status"] == "ok"


async def test_a_payload_the_log_would_not_take_fails_for_good(acts):
    from agent_executor.models import LogEvent

    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.record_event, LogEvent("s1", "acme", 0, Kind.INPUT, {"messages": "not a list"}))
    assert e.value.type == "BadPayload" and e.value.non_retryable


async def test_a_write_after_the_session_ended_is_refused_for_good(acts, log):
    await log.close_session("acme", "s1", datetime.now(timezone.utc))
    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.call_model, model_request())
    assert e.value.type == "SessionClosed" and e.value.non_retryable


@pytest.mark.parametrize("tenant,session", [("acme corp", "s1"), ("a/b", "s1"), ("acme", "../x"), ("x" * 300, "s1")])
async def test_an_id_the_log_would_refuse_fails_for_good_instead_of_retrying_forever(acts, tenant, session):
    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.call_model, ModelRequest(session, 0, [], [tool("lookup")], False, tenant))
    assert e.value.non_retryable and e.value.type == "BadId"


async def test_closing_with_a_bad_id_is_not_retried(acts):
    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.close_session_log, SessionEnd("s1", "bad tenant"))
    assert e.value.non_retryable


async def test_a_log_outage_at_the_end_does_not_hold_a_finished_session_open(env, tmp_path, log):
    async def broken(*args):
        raise RuntimeError("the session log database is down")

    log.close_session = broken
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), session_log=log)
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent([{"do": "finish"}]), "hi"),
            id=session_id, task_queue=TASK_QUEUE + session_id)
        assert (await outcome(handle)).status == "finished"  # a few bounded tries, then it ends anyway


async def test_a_cancelled_session_still_closes_its_log(env, tmp_path, log):
    """The cleanup runs in the workflow's finally block; check that a cancel does not skip it."""
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), session_log=log)
    script = [{"do": "ask_human", "question": "ok?"}]  # waits for a human, holding no worker
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script), "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
        for _ in range(100):
            if await handle.query(AgentSession.open_step) == 0:
                break
            await __import__("asyncio").sleep(0.05)
        await handle.cancel()
        with pytest.raises(Exception):
            await handle.result()
    assert ("acme", session_id) in log.ended


async def test_when_the_log_is_down_after_the_tool_already_ran_the_error_is_not_reported_as_not_made(acts, log):
    call = ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme")
    await on_attempt(1).run(acts.run_tool, call)  # attempt 1 ran the tool (then, say, the worker died)

    async def down(entry):
        raise RuntimeError("down")

    log.append = down
    with pytest.raises(ApplicationError) as e:
        await on_attempt(2).run(acts.run_tool, ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme"))
    assert e.value.type == "SessionLogDown"  # the workflow will say "outcome unknown", not "the call was not made"


# ---- through the workflow ----

async def run_to_the_end(env, tmp_path, log, script, **kw):
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    model = ScriptedModel(record=True)
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), model=model, session_log=log)
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script, **kw), "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
        result = await outcome(handle)
    return session_id, model, result


async def test_a_denied_call_is_in_the_log_and_so_in_the_next_context(env, tmp_path, log):
    sid, model, result = await run_to_the_end(env, tmp_path, log, [tool("send_email", to="x"), {"do": "finish"}], grants=("read",))
    stored = (await log.get("acme", sid, 0, Kind.TOOL_RESULT)).payload
    assert (stored.tool, stored.status) == ("send_email", "denied")
    assert {"role": "tool", "step": 0, "tool": "send_email", "status": "denied"} in model.seen[-1].history


async def test_the_model_call_waits_while_the_log_cannot_take_the_messages_and_then_goes_on(env, tmp_path, log):
    real, failures = log.append, [2]

    async def flaky(entry):
        if entry.kind is Kind.INPUT and failures[0]:
            failures[0] -= 1
            raise RuntimeError("down")
        return await real(entry)

    log.append = flaky
    sid, model, result = await run_to_the_end(env, tmp_path, log, [{"do": "finish"}])
    assert result.status == "finished" and failures[0] == 0
    assert model.seen[0].history == [{"role": "user", "content": "hi"}]  # never called before the message was in the log


async def test_what_crosses_a_continue_as_new_carries_no_conversation():
    from shared.contract import SessionState

    assert "history" not in {f.name for f in dataclasses.fields(SessionState)}


# ---- the context budget, through the activity ----

def use_context(acts, config):
    """Gives the activities another context configuration (the builder holds its own copy)."""
    from agent_executor.context.builder import ContextBuilder

    acts._context = config
    acts._view = ContextBuilder(config, acts.log, acts._model.summarize)


def small_window(acts, window, summaries=False):
    """A model with a small window. Summaries are off unless asked for: most of these tests are about dropping the oldest steps."""
    from agent_executor.context.config import ContextConfig, ModelLimits, Summaries

    use_context(acts, ContextConfig(default=ModelLimits(window_tokens=window, reserve_tokens=0, safety_margin=0), summaries=Summaries(enabled=summaries)))


async def fill(log, steps, size=200):
    await log.append(put("acme", "s1", 0, Kind.INPUT, InputPayload(messages=[{"content": "the task"}])))
    for n in range(steps):
        await log.append(put("acme", "s1", n, Kind.MODEL_REPLY, ModelReplyPayload(action=tool("lookup", q="x" * size))))
        await log.append(put("acme", "s1", n, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"out": "y" * size})))


async def test_a_long_conversation_is_fitted_for_the_model_and_the_log_keeps_all_of_it(acts, log):
    await fill(log, 30)
    small_window(acts, 1500)
    await on_attempt(1).run(acts.call_model, model_request(30))
    seen = seen_by_the_model(acts, 30)
    assert seen[0] == {"role": "user", "content": "the task"} and "not shown here" in seen[1]["content"]
    assert len(seen) < 30 * 2
    assert len(await log.read("acme", "s1")) == 1 + 30 * 2 + 1  # nothing was removed from the log (and the new reply is in it)


async def test_a_retry_gets_the_stored_reply_and_the_same_log_gives_the_same_view(acts, log):
    await fill(log, 30)
    small_window(acts, 1500)
    first = await on_attempt(1).run(acts.call_model, model_request(30))
    assert await on_attempt(2).run(acts.call_model, model_request(30)) == first  # the stored reply: the model is not called again
    assert len(acts._model.seen) == 1
    from agent_executor.context.tokens import ApproxTokenCounter
    from agent_executor.context.window import fit
    from agent_executor.session_log.context import build_context
    entries = await log.read("acme", "s1", 30 * 4 + 3)
    view = lambda: fit(build_context(entries, 30), acts._context.default.budget(), ApproxTokenCounter()).messages  # noqa: E731
    assert view() == view() == acts._model.seen[0].history  # the same log gives the same view, so a re-run could not differ


async def test_a_task_that_cannot_fit_fails_the_step_for_good(acts, log):
    await log.append(put("acme", "s1", 0, Kind.INPUT, InputPayload(messages=[{"content": "x" * 5000}])))
    small_window(acts, 100)
    with pytest.raises(ApplicationError) as e:
        await on_attempt(1).run(acts.call_model, model_request(0))
    assert e.value.type == "ContextTooLarge" and e.value.non_retryable


async def test_the_model_name_picks_the_budget(acts, log):
    from agent_executor.context.config import ContextConfig, ModelLimits

    await fill(log, 30)
    from agent_executor.context.config import Summaries

    use_context(acts, ContextConfig(default=ModelLimits(window_tokens=1_000_000, reserve_tokens=0, safety_margin=0),
                                    models={"small": ModelLimits(window_tokens=1500, reserve_tokens=0, safety_margin=0)}, summaries=Summaries(enabled=False)))
    await on_attempt(1).run(acts.call_model, ModelRequest("s1", 30, [], [tool("lookup")], False, "acme", "small"))
    assert "not shown here" in str(seen_by_the_model(acts, 30))
    await on_attempt(1).run(acts.call_model, ModelRequest("s1", 31, [], [tool("lookup")], False, "acme", "big"))
    assert "not shown here" not in str(seen_by_the_model(acts, 31))


async def test_a_session_much_longer_than_the_window_runs_to_the_end_and_the_model_never_sees_more_than_its_budget(env, tmp_path, log):
    from agent_executor.context.tokens import ApproxTokenCounter

    session_id = f"s-{uuid.uuid4().hex[:8]}"
    model = ScriptedModel(record=True)
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), model=model, session_log=log)
    small_window(acts, 2000)
    script = [tool("lookup", k="x" * 100)] * 40 + [{"do": "finish"}]
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script, step_cap=100), "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
        result = await outcome(handle)
    assert result.status == "finished" and result.steps == 40
    counter = ApproxTokenCounter()
    assert max(sum(counter.count(m) for m in r.history) for r in model.seen) <= 2000
    assert any("not shown here" in str(r.history) for r in model.seen)  # and it was long enough to need it
    assert len(result.history) > 80  # the whole conversation is still in the log


# ---- stubbing and read_result ----

async def run_stub_session(env, tmp_path, log, with_read_result=True):
    from shared.agent import AgentVersion
    from shared.tool_catalog import TOOL_CATALOG

    session_id = f"s-{uuid.uuid4().hex[:8]}"
    model = ScriptedModel(record=True)
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), model=model, session_log=log)
    script = [tool("lookup", blob="b" * 12_000)] + [tool("lookup", k=str(i)) for i in range(3)] + [
        {"do": "tool", "tool": "read_result", "args": {"step": 0}}, {"do": "finish"}]
    tools = [t for t in TOOL_CATALOG.values() if with_read_result or t.name != "read_result"]
    version = AgentVersion("a", 1, tools, ["read", "write", "code", "email"], 20, script)
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", version, "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
        result = await outcome(handle)
    return session_id, model, result


def tool_message(history, step):
    return next(m for m in history if m["role"] == "tool" and m["step"] == step)


async def test_a_large_old_result_is_shown_as_a_stub_and_can_be_read_back_in_full(env, tmp_path, log):
    sid, model, result = await run_stub_session(env, tmp_path, log)
    assert result.status == "finished"
    assert tool_message(model.seen[2].history, 0)["value"].get("stub") is None  # still among the newest steps: whole
    stubbed = tool_message(model.seen[4].history, 0)["value"]  # step 4 is where the model asks for it
    assert stubbed["stub"] is True and stubbed["chars"] > 12_000 and '"step": 0' in stubbed["to_read_it"]
    fetched = tool_message(result.history, 4)  # what the read_result call returned
    assert fetched["status"] == "ok" and fetched["value"]["text"].startswith('{"tool": "lookup"') and fetched["value"]["next_offset"] == 8000
    assert len(json.dumps((await log.get("acme", sid, 0, Kind.TOOL_RESULT)).payload.value)) > 12_000  # the log kept the whole result


async def test_an_agent_without_read_result_is_never_shown_a_stub(env, tmp_path, log):
    sid, model, result = await run_stub_session(env, tmp_path, log, with_read_result=False)
    assert "stub" not in str([r.history for r in model.seen])
    assert tool_message(model.seen[4].history, 0)["value"]["args"]["blob"] == "b" * 12_000  # whole: there is no way back to promise


async def test_read_result_reads_only_this_sessions_past_results_and_says_so_otherwise(acts, log):
    await log.append(put("acme", "s1", 0, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"out": "hello"})))
    await log.append(put("acme", "s1", 1, Kind.TOOL_RESULT, ToolResultPayload(tool="send_email", status="denied")))
    await log.append(put("acme", "s2", 0, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"out": "another session"})))
    await log.append(put("globex", "s1", 0, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"out": "another tenant"})))

    async def read(args, step=5):
        return await on_attempt(1).run(acts.run_tool, ToolCall("s1", step, "read_result", args, "acme"))

    ok = await read({"step": 0})
    assert ok["status"] == "ok" and "hello" in ok["value"]["text"] and "another" not in str(ok)
    for bad in ({"step": 1}, {"step": 9}, {"step": 5}, {"step": "0"}, {"step": 0, "offset": -1}, {}, {"step": True}):
        assert (await read(bad))["status"] == "error", bad
    assert acts._tools.ledger.counts() == {}  # the tool service was never asked: it only reads


# ---- summaries ----

def with_summaries(acts, window, **summary_settings):
    from agent_executor.context.config import ContextConfig, ModelLimits, Summaries

    use_context(acts, ContextConfig(default=ModelLimits(window_tokens=window, reserve_tokens=0, safety_margin=0), summaries=Summaries(**summary_settings)))


def summaries_in(log, session="s1"):
    from agent_executor.session_log.models import SummaryPayload  # noqa: F401

    return [e for e in log.read_any_tenant(session) if e.kind is Kind.SUMMARY]


async def test_a_summary_is_made_when_the_context_nears_the_budget_and_it_replaces_the_early_steps_for_the_model(acts, log):
    await fill(log, 30)
    with_summaries(acts, 2500)
    await on_attempt(1).run(acts.call_model, model_request(30))
    [stored] = summaries_in(log)
    assert stored.step == stored.payload.through_step and 0 < stored.step < 29 and stored.payload.from_step == 0
    seen = seen_by_the_model(acts, 30)
    assert seen[0] == {"role": "user", "content": "the task"} and seen[1]["summary"] is True and stored.payload.text in seen[1]["content"]
    assert min(m["step"] for m in seen[2:] if m["role"] == "assistant") == stored.step + 1  # what follows the summary starts right after it
    assert len(await log.read("acme", "s1")) == 1 + 30 * 2 + 1 + 1  # every message is still in the log, plus the summary and the reply


async def test_a_retry_finds_the_summary_and_does_not_pay_for_another(acts, log):
    await fill(log, 30)
    with_summaries(acts, 2500)
    await on_attempt(1).run(acts.call_model, model_request(30))
    # The worker died after the summary was stored but before the reply: the entry for the reply is gone, the summary is not.
    del log._entries[("acme", "s1", seq_for(30, Kind.MODEL_REPLY))]
    await on_attempt(2).run(acts.call_model, model_request(30))
    assert len(acts._model.summaries) == 1 and len(summaries_in(log)) == 1


async def test_no_summary_is_made_while_the_context_is_comfortable_or_when_they_are_turned_off(acts, log):
    await fill(log, 5)
    with_summaries(acts, 1_000_000)
    await on_attempt(1).run(acts.call_model, model_request(5))
    assert summaries_in(log) == []
    await fill(log, 30)
    with_summaries(acts, 2500, enabled=False)
    await on_attempt(1).run(acts.call_model, model_request(30))
    assert summaries_in(log) == [] and "not shown here" in str(seen_by_the_model(acts, 30))  # the old way: drop the oldest


async def test_the_summary_is_written_by_the_model_the_settings_name_or_else_the_agents_own(acts, log):
    await fill(log, 30)
    with_summaries(acts, 2500, model="cheap-summariser")
    await on_attempt(1).run(acts.call_model, ModelRequest("s1", 30, [], [tool("lookup")], False, "acme", "big-model"))
    assert acts._model.summaries[0].model == "cheap-summariser" and summaries_in(log)[0].payload.model == "cheap-summariser"
    await log.append(put("acme", "s2", 0, Kind.INPUT, InputPayload(messages=[{"content": "task"}])))
    for n in range(30):
        await log.append(put("acme", "s2", n, Kind.MODEL_REPLY, ModelReplyPayload(action=tool("lookup", q="x" * 200))))
        await log.append(put("acme", "s2", n, Kind.TOOL_RESULT, ToolResultPayload(tool="lookup", status="ok", value={"out": "y" * 200})))
    with_summaries(acts, 2500)
    await on_attempt(1).run(acts.call_model, ModelRequest("s2", 30, [], [tool("lookup")], False, "acme", "big-model"))
    assert acts._model.summaries[1].model == "big-model"


async def test_a_summary_is_scrubbed_like_everything_a_tool_did(acts, log):
    await fill(log, 30)
    acts._model.summarize = lambda req: "the key was api_key=hunter22hunter, then it moved on"
    with_summaries(acts, 2500)
    await on_attempt(1).run(acts.call_model, model_request(30))
    assert "hunter22hunter" not in str(summaries_in(log)[0].payload) and "hunter22hunter" not in str(seen_by_the_model(acts, 30))


async def test_when_the_summarising_model_fails_nothing_is_stored_and_the_step_is_retried(acts, log):
    await fill(log, 30)

    def down(req):
        raise ConnectionError("the summarising model is unreachable")

    acts._model.summarize = down
    with_summaries(acts, 2500)
    with pytest.raises(ConnectionError):  # an ordinary failure: Temporal retries the activity, as for any model call
        await on_attempt(1).run(acts.call_model, model_request(30))
    assert summaries_in(log) == [] and await log.get("acme", "s1", 30, Kind.MODEL_REPLY) is None


async def test_a_session_far_longer_than_the_window_is_summarised_a_few_times_and_the_model_never_sees_more_than_its_budget(env, tmp_path, log):
    from agent_executor.context.tokens import ApproxTokenCounter

    session_id = f"s-{uuid.uuid4().hex[:8]}"
    model = ScriptedModel(record=True)
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), model=model, session_log=log)
    with_summaries(acts, 2500)
    script = [tool("lookup", k="x" * 100)] * 80 + [{"do": "finish"}]
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script, step_cap=200), "hi"), id=session_id, task_queue=TASK_QUEUE + session_id)
        result = await outcome(handle)
    assert result.status == "finished" and result.steps == 80
    counter = ApproxTokenCounter()
    assert max(sum(counter.count(m) for m in r.history) for r in model.seen) <= 2500
    made = summaries_in(log, session_id)
    assert 3 <= len(made) <= 12 and len(model.summaries) == len(made)  # rare: each one makes room for many steps, not one per step
    assert len({e.step for e in made}) == len(made)  # each reaches further than the one before: one per last step covered
    assert not any("not shown here" in str(r.history) for r in model.seen)  # the summary did the work: nothing needed dropping
    assert len(result.history) == 1 + 80 * 2 + 1  # the whole conversation is still in the log: the task, 80 steps, the final reply
