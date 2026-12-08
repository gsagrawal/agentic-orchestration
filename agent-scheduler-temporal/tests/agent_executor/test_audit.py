"""The executor records every tool call before it happens, and does not make a call it could not record."""
import dataclasses
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment
from temporalio.worker import Replayer, Worker

from agent_executor.activities import Activities
from agent_executor.models import AuditCall
from agent_executor.workflow import AgentSession
from fakes.audit_publisher import FailingAudit, FileAuditPublisher
from fakes.sandbox import FakeSandboxController
from shared.contract import TASK_QUEUE, SessionInput
from tests.agent_executor.test_workflow import agent, tool
from tests.helpers import outcome
from tool_service.service import ToolService


@pytest.fixture
def tool_service(tmp_path):
    return ToolService(str(tmp_path / "tools.db"))


@pytest.fixture
def sink(tmp_path):
    return FileAuditPublisher(str(tmp_path / "audit.jsonl"))


async def run(env, tool_service, tmp_path, script, audit, grants=("read", "write", "code", "email")):
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(tool_service, FakeSandboxController(str(tmp_path / "s.db")), audit=audit)
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script, grants=grants), "hi", user="alice"),
            id=session_id, task_queue=TASK_QUEUE + session_id)
        result = await outcome(handle)
    return session_id, result, handle


async def test_every_call_leaves_an_event_with_who_what_and_the_decision(env, tool_service, tmp_path, sink):
    script = [tool("lookup", q="a"), tool("send_email", to="x"), tool("no_such_tool"), {"do": "finish"}]
    sid, result, _ = await run(env, tool_service, tmp_path, script, sink, grants=("read",))
    events = sink.read_all()
    assert [(e.step, e.tool, e.decision) for e in events] == [(0, "lookup", "allowed"), (1, "send_email", "denied"), (2, "no_such_tool", "denied")]
    first = events[0]
    assert (first.tenant, first.user, first.agent_id, first.agent_version, first.session_id) == ("acme", "alice", "a", 1, sid)
    assert first.event_id == f"{sid}:0:executor.authorize" and first.args == {"q": "a"} and first.log_point == "executor.authorize"
    assert events[1].reason == "grant 'email' not held"
    assert events[2].reason == "unknown tool"


async def test_the_event_is_published_before_the_effect(env, tool_service, tmp_path, sink):
    seen = []
    real = tool_service.execute

    def spy(key, attempt, name, args):
        seen.append([e.event_id for e in sink.read_all()])  # what was on the stream when the effect happened
        return real(key, attempt, name, args)

    tool_service.execute = spy
    sid, *_ = await run(env, tool_service, tmp_path, [tool("lookup"), {"do": "finish"}], sink)
    assert seen == [[f"{sid}:0:executor.authorize"]]


async def test_when_the_audit_stream_is_down_the_call_is_not_made_and_the_model_is_told(env, tool_service, tmp_path, sink):
    down = FailingAudit(sink)  # always down
    script = [tool("set_value", k="a", v="1"), tool("lookup"), {"do": "finish"}]
    sid, result, _ = await run(env, tool_service, tmp_path, script, down)
    assert result.status == "finished"  # the session carries on
    tool_results = [h for h in result.history if h["role"] == "tool"]
    assert [h["status"] for h in tool_results] == ["error", "error"]
    assert tool_results[0]["value"] == {"error": "audit unavailable: the call was not made"}
    assert tool_service.ledger.counts() == {}  # no effect happened
    assert result.counters.audit_unavailable == 2 and result.counters.tool_calls == 0
    assert down.attempts == 10  # five tries for each of the two calls, then give up


async def test_the_event_time_is_the_workflow_time_so_a_retry_repeats_it_exactly(env, tool_service, tmp_path, sink):
    sid, result, handle = await run(env, tool_service, tmp_path, [tool("lookup"), tool("lookup"), {"do": "finish"}], sink)
    first, second = sink.read_all()
    assert first.ts != second.ts and first.ts.endswith("+00:00")  # workflow time moves on between steps
    # What the retry sees is the activity input recorded in the history: the same ts however many attempts there are.
    from temporalio.api.enums.v1 import EventType
    from temporalio.converter import DataConverter
    scheduled = []
    async for ev in handle.fetch_history_events():
        if ev.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED and ev.activity_task_scheduled_event_attributes.activity_type.name == "audit_tool_call":
            [c] = await DataConverter.default.decode(ev.activity_task_scheduled_event_attributes.input.payloads)
            scheduled.append(c["ts"])
    assert scheduled == [first.ts, second.ts]


async def test_a_short_outage_is_ridden_out_and_leaves_one_record(env, tool_service, tmp_path, sink):
    flaky = FailingAudit(sink, failures=2)
    sid, result, _ = await run(env, tool_service, tmp_path, [tool("set_value", k="a", v="1"), {"do": "finish"}], flaky)
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["ok"]
    assert tool_service.ledger.count(f"{sid}:0") == 1
    assert [e.event_id for e in sink.read_all()] == [f"{sid}:0:executor.authorize"]  # not three
    assert result.counters.audit_unavailable == 0


async def test_a_denied_call_stays_denied_when_it_cannot_be_recorded(env, tool_service, tmp_path, sink):
    sid, result, _ = await run(env, tool_service, tmp_path, [tool("send_email", to="x"), {"do": "finish"}], FailingAudit(sink), grants=("read",))
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["denied"]
    assert result.counters.tool_denied == 1 and result.counters.audit_unavailable == 1


async def test_without_an_audit_publisher_nothing_changes(env, tool_service, tmp_path):
    sid, result, _ = await run(env, tool_service, tmp_path, [tool("lookup"), {"do": "finish"}], None)
    assert [h["status"] for h in result.history if h["role"] == "tool"] == ["ok"] and result.counters.audit_unavailable == 0


async def test_the_workflow_still_replays_with_audit_on(env, tool_service, tmp_path, sink):
    _, _, handle = await run(env, tool_service, tmp_path, [tool("lookup"), {"do": "finish"}], sink)
    await Replayer(workflows=[AgentSession]).replay_workflow(await handle.fetch_history())


def call(**over):
    base = dict(session_id="s1", tenant="acme", user="u", agent_id="a", agent_version=1, step=0, tool="lookup", args={}, decision="allowed",
                ts="2026-01-01T00:00:00+00:00")
    return AuditCall(**{**base, **over})


async def test_a_malformed_event_fails_for_good_instead_of_retrying(tmp_path, sink):
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), audit=sink)
    env = ActivityEnvironment()
    with pytest.raises(ApplicationError) as e:
        await env.run(acts.audit_tool_call, call(tenant="bad tenant"))
    assert e.value.type == "BadAuditEvent" and e.value.non_retryable
    with pytest.raises(ApplicationError) as e:  # an unavailable stream is retryable
        await env.run(Activities(ToolService(str(tmp_path / "t2.db")), FakeSandboxController(str(tmp_path / "s2.db")), audit=FailingAudit(sink)).audit_tool_call, call())
    assert e.value.type == "AuditUnavailable" and not e.value.non_retryable


async def test_the_user_who_started_the_session_through_the_api_is_in_the_event(dev_env, tmp_path, sink):
    from tests.helpers import System

    # The manager keeps its state in search attributes, so this one needs the dev server (as the API tests do).
    async with System(dev_env, tmp_path, "q-audit-user", audit=sink) as s:
        sid = await s.start("setter", user="alice")  # X-User: alice, through the manager and its Temporal client
        await s.handle(sid).result()
    events = sink.read_all()
    assert events and {e.user for e in events} == {"alice"} and {e.tenant for e in events} == {s.tenant}
    assert {e.agent_id for e in events} == {"setter"}


async def test_a_session_with_no_tenant_fails_at_its_first_step_and_no_call_is_made_or_audited(env, tool_service, tmp_path, sink):
    # The model's context is read from the session log by tenant, so a session without one cannot run at all.
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(tool_service, FakeSandboxController(str(tmp_path / "s.db")), audit=sink)
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "", agent([tool("lookup"), {"do": "finish"}]), "hi"), id=session_id,
            task_queue=TASK_QUEUE + session_id)
        with pytest.raises(WorkflowFailureError) as e:
            await handle.result()
    assert "no tenant" in str(e.value.cause.cause)
    assert sink.read_all() == [] and tool_service.ledger.counts() == {}


async def test_closing_closes_every_part_even_if_one_fails(tmp_path):
    closed = []

    class Part:
        def __init__(self, name, fail=False):
            self.name, self.fail = name, fail

        async def close(self):  # the session log's close is async
            closed.append(self.name)
            if self.fail:
                raise RuntimeError(self.name)

    class SyncPart(Part):
        def close(self):  # the audit publisher's close is not
            closed.append(self.name)

    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")),
                      session_log=Part("log", fail=True), audit=SyncPart("audit"))
    await acts.close()  # does not raise: it runs at shutdown, possibly because of another error
    assert closed == ["log", "audit"]  # the audit producer was still closed (flushed)


def test_a_worker_without_audit_configured_says_so(monkeypatch, caplog):
    from agent_executor.worker import audit_from_env

    monkeypatch.delenv("AUDIT_FAKE_FILE", raising=False)
    with caplog.at_level("WARNING"):
        assert audit_from_env() is None
    assert "NOT being audited" in caplog.text


def test_with_audit_required_a_worker_without_a_publisher_refuses_to_start(monkeypatch):
    from agent_executor.worker import audit_from_env

    monkeypatch.delenv("AUDIT_FAKE_FILE", raising=False)
    monkeypatch.setenv("AUDIT_REQUIRED", "1")
    with pytest.raises(RuntimeError, match="AUDIT_REQUIRED"):
        audit_from_env()


async def test_with_session_log_required_a_worker_without_a_log_refuses_to_start(monkeypatch, tmp_path):
    from agent_executor.config import ExecutorSettings
    from agent_executor.worker import open_log_or_local_fake

    monkeypatch.delenv("SESSION_LOG_DSN", raising=False)
    monkeypatch.setenv("SESSION_LOG_REQUIRED", "1")
    with pytest.raises(RuntimeError, match="SESSION_LOG_REQUIRED"):
        await open_log_or_local_fake(ExecutorSettings(), tmp_path)
    monkeypatch.delenv("SESSION_LOG_REQUIRED")
    await (await open_log_or_local_fake(ExecutorSettings(), tmp_path)).close()  # without the strict mode: the local fake


def test_the_executor_picks_kafka_the_file_fake_or_neither_from_the_environment(monkeypatch, tmp_path):
    from agent_executor.worker import audit_from_env
    from audit.kafka_publisher import KafkaAuditPublisher

    for name in ("AUDIT_FAKE_FILE", "AUDIT_KAFKA_BOOTSTRAP", "AUDIT_REQUIRED"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AUDIT_FAKE_FILE", str(tmp_path / "a.jsonl"))
    assert isinstance(audit_from_env(), FileAuditPublisher)
    monkeypatch.setenv("AUDIT_KAFKA_BOOTSTRAP", "127.0.0.1:1")  # both set: refused, not guessed
    with pytest.raises(RuntimeError, match="choose one"):
        audit_from_env()
    monkeypatch.delenv("AUDIT_FAKE_FILE")
    publisher = audit_from_env()  # building the client does not need the broker to be up
    try:
        assert isinstance(publisher, KafkaAuditPublisher)
    finally:
        publisher.close()


async def test_an_event_the_stream_will_never_take_is_not_reported_as_an_outage(tmp_path):
    from audit.publisher import AuditRejected

    class TooBig:
        def publish(self, event):
            raise AuditRejected("message too large")

        def close(self):
            pass

    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), audit=TooBig())
    with pytest.raises(ApplicationError) as e:
        await ActivityEnvironment().run(acts.audit_tool_call, call())
    assert e.value.type == "BadAuditEvent" and e.value.non_retryable  # the workflow tells the model "invalid entry", not "audit unavailable"


async def test_a_failure_setting_up_the_session_log_does_not_leave_the_audit_publisher_open(monkeypatch, tmp_path):
    import agent_executor.worker as worker

    closed = []

    class Pub:
        def close(self):
            closed.append("audit")

    async def broken(settings):
        raise RuntimeError("SESSION_LOG_KEY is not set")

    monkeypatch.setattr(worker, "audit_from_env", lambda settings=None: Pub())
    monkeypatch.setattr(worker, "open_session_log", broken)
    with pytest.raises(RuntimeError, match="SESSION_LOG_KEY"):
        await worker.build_activities(str(tmp_path))
    assert closed == ["audit"]


async def test_arguments_that_cannot_be_made_into_json_fail_for_good_not_as_an_outage(tmp_path, sink):
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), audit=sink)
    deep = current = []
    for _ in range(5000):
        current.append([])
        current = current[0]
    for args in ({"a": 1, 2: "x"}, {"deep": deep}):  # mixed key types; absurd nesting
        with pytest.raises(ApplicationError) as e:
            await ActivityEnvironment().run(acts.audit_tool_call, call(args=args))
        assert e.value.type == "BadAuditEvent" and e.value.non_retryable


async def test_the_audit_activity_is_bounded_in_how_long_it_may_wait_for_a_worker(env, tool_service, tmp_path, sink):
    from datetime import timedelta

    from temporalio.api.enums.v1 import EventType

    _, _, handle = await run(env, tool_service, tmp_path, [tool("lookup"), {"do": "finish"}], sink)
    found = []
    async for ev in handle.fetch_history_events():
        if ev.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
            attrs = ev.activity_task_scheduled_event_attributes
            if attrs.activity_type.name == "audit_tool_call":
                found.append(attrs.schedule_to_start_timeout.ToTimedelta())
    assert found == [timedelta(seconds=60)]  # without it a task nobody picks up would hold the workflow open


async def test_stalled_audit_publishes_cannot_exhaust_the_threads_everything_else_shares(tmp_path):
    import asyncio
    import threading
    import time

    from agent_executor.activities import AUDIT_PUBLISH_THREADS

    release = threading.Event()

    class Stalled:
        def publish(self, event):
            release.wait(30)  # a disk or a lock that never comes back

        def close(self):
            pass

    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), audit=Stalled())
    env = ActivityEnvironment()
    stuck = [asyncio.ensure_future(env.run(acts.audit_tool_call, call(step=i))) for i in range(AUDIT_PUBLISH_THREADS)]
    await asyncio.sleep(0.3)  # every audit thread is now stuck
    start = time.monotonic()
    with pytest.raises(ApplicationError) as e:  # one more: refused at once (retryable), it does not queue behind the stuck ones
        await env.run(acts.audit_tool_call, call(step=99))
    assert e.value.type == "AuditUnavailable" and "busy" in str(e.value) and time.monotonic() - start < 1
    # The threads that tool calls, the sandbox and the session log share are untouched.
    assert await asyncio.wait_for(asyncio.to_thread(lambda: "free"), 2) == "free"
    release.set()
    await asyncio.gather(*stuck)
    await acts.close()


async def test_an_audit_publish_that_takes_too_long_is_unavailable_not_a_hang(tmp_path, monkeypatch):
    import asyncio
    import threading

    import agent_executor.activities as module

    monkeypatch.setattr(module, "AUDIT_PUBLISH_WAIT_S", 0.2)
    release = threading.Event()

    class Slow:
        def publish(self, event):
            release.wait(10)

        def close(self):
            pass

    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), audit=Slow())
    with pytest.raises(ApplicationError) as e:
        await ActivityEnvironment().run(acts.audit_tool_call, call())
    assert e.value.type == "AuditUnavailable" and "did not finish" in str(e.value)
    release.set()
    await acts.close()
