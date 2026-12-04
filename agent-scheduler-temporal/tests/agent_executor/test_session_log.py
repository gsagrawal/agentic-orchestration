"""The executor writes the session log at each state change, and a retry reuses what an earlier attempt stored."""
import dataclasses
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
from agent_executor.session_log.models import Entry, Kind, ToolRequestPayload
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


async def test_a_whole_session_leaves_three_entries_per_tool_step(env, tmp_path, log):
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
        (0, Kind.MODEL_REPLY), (0, Kind.TOOL_REQUEST), (0, Kind.TOOL_RESULT),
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
    assert (await log.get("acme", "s1", 0, Kind.TOOL_REQUEST)).payload.args == {"k": "a", "v": "1"}


async def test_the_workflow_gets_the_real_result_and_the_log_the_scrubbed_one(acts, log):
    from tool_service.service import ToolResult

    acts._tools.execute = lambda *a, **k: ToolResult("ok", {"out": "api_key=hunter22hunter"})
    result = await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "lookup", {}, "acme"))
    assert result["value"] == {"out": "api_key=hunter22hunter"}  # the agent sees what the tool returned, log on or off
    assert "hunter22hunter" not in str((await log.get("acme", "s1", 0, Kind.TOOL_RESULT)).payload)


async def test_a_log_failure_after_the_effect_does_not_fail_the_call(acts, log):
    real = log.append

    async def flaky(entry):
        if entry.kind is Kind.TOOL_RESULT:
            raise RuntimeError("the session log database dropped the connection")
        return await real(entry)

    log.append = flaky
    result = await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "set_value", {"k": "a", "v": "1"}, "acme"))
    assert result["status"] == "ok"  # the email was sent; the model must not be told it failed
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


async def test_a_call_with_no_tenant_is_not_logged_instead_of_failing_the_session(acts, log):
    # An activity scheduled before the log was switched on has no tenant; the session must not die for it.
    assert (await on_attempt(1).run(acts.call_model, ModelRequest("s1", 0, [], [tool("lookup")], False)))["do"] == "tool"
    assert (await on_attempt(1).run(acts.run_tool, ToolCall("s1", 0, "lookup", {}, "")))["status"] == "ok"
    assert await log.read("acme", "s1") == []


async def test_without_a_session_log_nothing_changes(tmp_path):
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")))
    assert (await on_attempt(1).run(acts.call_model, model_request()))["do"] == "tool"
    await on_attempt(1).run(acts.close_session_log, SessionEnd("s1", "acme"))  # a no-op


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
