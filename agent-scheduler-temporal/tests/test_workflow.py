"""Step 2 tests: the AgentSession workflow in the Temporal test environment (time skipping)."""
import uuid

import pytest
from temporalio.worker import Replayer, Worker

from agent_scheduler_temporal.activities import Activities
from agent_scheduler_temporal.agent import AgentVersion
from agent_scheduler_temporal.models import TASK_QUEUE, SessionInput
from agent_scheduler_temporal.sandbox import FakeSandboxController
from agent_scheduler_temporal.tool_service import ToolService
from agent_scheduler_temporal.tools import FakeTools
from agent_scheduler_temporal.workflow import AgentSession
from tests.helpers import outcome


def tool(name, **args):
    return {"do": "tool", "tool": name, "args": args}


def agent(script, grants=("read", "write", "code", "email"), step_cap=20, loop=False):
    return AgentVersion("a", 1, list(FakeTools.SPECS.values()), list(grants), step_cap, script, loop)


@pytest.fixture
def tool_service(tmp_path):
    return ToolService(str(tmp_path / "tools.db"))


@pytest.fixture
def sandbox(tmp_path):
    return FakeSandboxController(str(tmp_path / "sandbox.db"))


@pytest.fixture
async def run_session(env, tool_service, sandbox):
    """Runs one session to its end on an in-process worker; returns (session id, outcome, handle)."""
    async def run(agent_version):
        session_id = f"s-{uuid.uuid4().hex[:8]}"
        acts = Activities(tool_service, sandbox)
        async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
            handle = await env.client.start_workflow(
                AgentSession.run,
                SessionInput(session_id, "tenant-1", agent_version, "hello"),
                id=session_id,
                task_queue=TASK_QUEUE + session_id,
            )
            return session_id, await outcome(handle), handle

    return run


async def test_normal_run_makes_each_effect_once_and_uses_the_sandbox_once(run_session, tool_service, sandbox):
    script = [tool("lookup", k="a"), tool("run_code", cmd="ls"), tool("run_code", cmd="pwd"), {"do": "finish"}]
    sid, result, _ = await run_session(agent(script))

    assert result.status == "finished"
    assert result.steps == 3
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["ok", "ok", "ok"]
    assert [tool_service.ledger.count(f"{sid}:{i}") for i in range(3)] == [1, 1, 1]
    # One sandbox created for the two code calls, then stopped at the end.
    assert sandbox.calls(sid) == [("ensure", True), ("ensure", False), ("stop", False)]


async def test_a_session_with_no_code_tool_never_touches_the_sandbox(run_session, sandbox):
    sid, _, _ = await run_session(agent([tool("lookup"), {"do": "finish"}]))
    assert sandbox.calls(sid) == []


async def test_tool_without_the_grant_is_denied_and_has_no_effect(run_session, tool_service):
    script = [tool("send_email", to="x"), tool("lookup"), {"do": "finish"}]
    sid, result, _ = await run_session(agent(script, grants=("read",)))

    tool_results = [h for h in result.history if h["role"] == "tool"]
    assert tool_results[0]["status"] == "denied"
    assert tool_results[1]["status"] == "ok"  # the session carries on
    assert tool_service.ledger.count(f"{sid}:0") == 0


async def test_a_tool_the_agent_version_does_not_list_is_denied(run_session):
    _, result, _ = await run_session(agent([tool("no_such_tool"), {"do": "finish"}]))
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["denied"]


async def test_step_cap_stops_the_poison_script(run_session, tool_service):
    sid, result, _ = await run_session(agent([tool("lookup")], step_cap=5, loop=True))
    assert result.status == "step_cap"
    assert result.steps == 5
    assert tool_service.ledger.duplicates() == []
    assert tool_service.ledger.count(f"{sid}:4") == 1
    assert tool_service.ledger.count(f"{sid}:5") == 0


async def test_workflow_replays_deterministically(run_session):
    script = [tool("lookup"), tool("run_code"), tool("send_email", to="x"), {"do": "finish"}]
    _, _, handle = await run_session(agent(script, grants=("read", "code")))
    # Replay raises if the workflow code takes a different path from its recorded history.
    await Replayer(workflows=[AgentSession]).replay_workflow(await handle.fetch_history())


async def test_model_is_told_when_the_sandbox_was_recreated(env, tool_service, tmp_path):
    from agent_scheduler_temporal.sandbox import FakeSandboxController
    from agent_scheduler_temporal.scripted_model import ScriptedModel
    from agent_scheduler_temporal.workflow import SANDBOX_RECREATED

    class DiesAfterFirstUse(FakeSandboxController):
        """FAKED: the sandbox disappears between the first and second code call."""

        def ensure(self, session_id):
            if self.calls(session_id):
                self.lose(session_id)
            return super().ensure(session_id)

    sbx, model = DiesAfterFirstUse(str(tmp_path / "s2.db")), ScriptedModel(record=True)
    acts = Activities(tool_service, sbx, model=model)
    script = [tool("run_code"), tool("run_code"), {"do": "finish"}]
    async with Worker(env.client, task_queue="q-recreated", workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput("s-recreated", "t", agent(script), "go"), id="s-recreated", task_queue="q-recreated"
        )
        result = await outcome(handle)  # the history is read by query, while the worker still runs
    notices = [m for m in result.history if m["role"] == "system"]
    assert [m["content"] for m in notices] == [SANDBOX_RECREATED]
    assert any(m.get("content") == SANDBOX_RECREATED for m in model.seen[-1].history)  # the model saw it


async def test_an_unknown_model_action_fails_the_session_instead_of_retrying_forever(run_session):
    from temporalio.client import WorkflowFailureError

    with pytest.raises(WorkflowFailureError):
        await run_session(agent([{"do": "dance"}]))


async def test_a_tool_the_service_has_no_metadata_for_fails_the_session_instead_of_retrying_forever(run_session):
    from temporalio.client import WorkflowFailureError

    from agent_scheduler_temporal.agent import ToolSpec

    ghost = ToolSpec("ghost", "api", idempotent=True, timeout_s=10, grant="read")
    broken = AgentVersion("a", 1, [ghost], ["read"], 5, [tool("ghost"), {"do": "finish"}])
    with pytest.raises(WorkflowFailureError):
        await run_session(broken)


async def test_counters_count_logical_model_and_tool_calls(run_session):
    script = [tool("lookup"), tool("run_code"), tool("send_email", to="x"), {"do": "finish"}]
    _, result, _ = await run_session(agent(script, grants=("read", "code")))  # send_email is not granted
    c = result.counters
    assert c.model_calls == 4  # three actions and the finish
    assert c.tool_calls == 2  # lookup and run_code ran; the denied call did not
    assert c.tool_denied == 1
    assert c.tool_outcome_unknown == 0
    assert c.tool_calls_by_tool == {"lookup": 1, "run_code": 1}


async def test_counters_can_be_queried_while_the_session_runs(env, tmp_path):
    from tests.helpers import System, wait_until

    async with System(env, tmp_path, "q-cnt-a") as s:
        sid = await s.start_direct("asker")  # ask_human, then lookup, then finish
        await wait_until(lambda: s._is(sid, 0))
        live = await s.handle(sid).query(AgentSession.counters)
        assert (live.model_calls, live.tool_calls) == (1, 0)  # only the question so far
        await s.reply_direct(sid, 0, "yes")
        assert (await s.handle(sid).result()).counters.tool_calls == 1
