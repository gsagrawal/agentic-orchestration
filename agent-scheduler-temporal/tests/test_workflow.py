"""Step 2 tests: the AgentSession workflow in the Temporal test environment (time skipping)."""
import uuid

import pytest
from temporalio.worker import Replayer, Worker

from agent_scheduler_temporal.activities import Activities
from agent_scheduler_temporal.agent import AgentVersion
from agent_scheduler_temporal.models import TASK_QUEUE, TOOL_MAX_ATTEMPTS, SessionInput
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


# ---------------------------------------------------------------- retries: tool errors versus infrastructure errors

class UnreachableService(ToolService):
    """The tool service cannot be reached at all (as if its database were locked): every call fails
    before anything is recorded, so there is no started marker. `calls` counts the attempts."""

    calls = 0

    def _begin(self, *args):
        UnreachableService.calls += 1
        raise ConnectionError("tool service unreachable")


@pytest.fixture
def run_with_tools(env, sandbox, tmp_path):
    """Like run_session, but with a tool service that fails on purpose."""

    async def run(agent_version, service_class=ToolService, **tool_options):
        service = service_class(str(tmp_path / f"flaky-{uuid.uuid4().hex[:6]}.db"), tools=FakeTools(**tool_options))
        session_id = f"s-{uuid.uuid4().hex[:8]}"
        acts = Activities(service, sandbox)
        async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
            handle = await env.client.start_workflow(
                AgentSession.run, SessionInput(session_id, "tenant-1", agent_version, "hello"),
                id=session_id, task_queue=TASK_QUEUE + session_id,
            )
            return session_id, await outcome(handle), service

    return run


@pytest.mark.parametrize("tool_name", ["lookup", "send_email"])
@pytest.mark.parametrize("fail,message", [("args", "invalid arguments"), ("tool", "the tool failed")])
async def test_a_tool_error_goes_to_the_model_and_is_not_retried(run_with_tools, tool_name, fail, message):
    script = [tool(tool_name, fail=fail), tool("lookup"), {"do": "finish"}]
    sid, result, service = await run_with_tools(agent(script))

    first = [h for h in result.history if h["role"] == "tool"][0]
    assert first["status"] == "error" and message in first["value"]["error"]  # the model sees what went wrong
    assert [attempt for attempt, _ in service.attempts(f"{sid}:0")] == [1]  # one attempt: no retry
    assert service.ledger.count(f"{sid}:0") == 0  # nothing was done
    assert result.status == "finished"  # and the session carries on
    assert (result.counters.tool_calls, result.counters.tool_errors) == (2, 1)


async def test_an_infrastructure_error_is_retried_and_an_idempotent_call_then_succeeds(run_with_tools):
    sid, result, service = await run_with_tools(agent([tool("set_value", k="a"), {"do": "finish"}]), infra_failures=2)

    assert [attempt for attempt, _ in service.attempts(f"{sid}:0")] == [1, 2, 3]  # two failures, then it worked
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["ok"]
    assert service.ledger.count(f"{sid}:0") == 1


async def test_after_an_infrastructure_error_a_non_idempotent_retry_says_outcome_unknown(run_with_tools):
    """The failure happened after the started marker was written, so attempt 2 cannot know whether the
    tool got through, and does not run it again: the other half of the retry rule."""
    sid, result, service = await run_with_tools(agent([tool("send_email", to="x"), {"do": "finish"}]), infra_failures=2)

    assert [attempt for attempt, _ in service.attempts(f"{sid}:0")] == [1, 2]
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["outcome_unknown"]
    assert service.ledger.count(f"{sid}:0") == 0  # and it was not run again


async def test_an_idempotent_call_that_keeps_failing_is_retried_up_to_the_maximum_then_reported_as_an_error(run_with_tools):
    sid, result, service = await run_with_tools(
        agent([tool("set_value", k="a"), tool("lookup"), {"do": "finish"}]), infra_failures=10**6
    )
    first = [h for h in result.history if h["role"] == "tool"][0]
    assert first["status"] == "error" and "after" in first["value"]["error"]  # safe to try again later
    assert [attempt for attempt, _ in service.attempts(f"{sid}:0")] == list(range(1, TOOL_MAX_ATTEMPTS + 1))  # bounded
    assert result.status == "finished"  # the session goes on without that call


@pytest.mark.parametrize("tool_name,status", [("set_value", "error"), ("send_email", "outcome_unknown")])
async def test_when_the_tool_service_cannot_be_reached_the_retries_stop_at_the_maximum(run_with_tools, tool_name, status):
    """No marker is ever written, so the workflow cannot tell whether anything ran. It stops after the
    maximum number of attempts and says "error" for an idempotent tool (safe to try again) and "outcome
    unknown" for one that is not (the safe answer when it cannot know)."""
    UnreachableService.calls = 0
    sid, result, service = await run_with_tools(
        agent([tool(tool_name, to="x", k="a"), tool("lookup"), {"do": "finish"}]), service_class=UnreachableService
    )
    assert UnreachableService.calls == 2 * TOOL_MAX_ATTEMPTS  # both tool calls in the script stop at the maximum
    first = [h for h in result.history if h["role"] == "tool"][0]
    assert first["status"] == status
    assert result.status == "finished"
