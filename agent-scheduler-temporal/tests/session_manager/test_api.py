"""Step 4 tests (and later API tests): the session manager API with admission quotas."""
import asyncio
import uuid

import httpx
import pytest
from temporalio.worker import Worker

from agent_executor.activities import Activities
from session_manager.handler.routes import create_app
from fakes.sandbox import FakeSandboxController
from session_manager.service.engine import StartOutcomeUnknown
from session_manager.service.manager import Quotas, SessionManager
from session_manager.client.temporal_client import TemporalClient
from tool_service.service import ToolService
from agent_executor.workflow import AgentSession


@pytest.fixture
def env(dev_env):
    """The manager keeps its state in search attributes, which only the dev server supports (the
    time-skipping test server does not), so every test in this file runs on the dev server in real
    time, with a unique tenant per test and short real timers where a timer is needed."""
    return dev_env


def uniq(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def make_api(env):
    def make(quotas: Quotas, task_queue: str):
        manager = SessionManager(TemporalClient(env.client, task_queue), quotas)
        return httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(manager)), base_url="http://api")

    return make


async def test_tenant_over_quota_is_refused_and_other_tenants_are_not_affected(make_api):
    # No worker runs, so every started session stays running and keeps its quota slot.
    acme, globex, small = uniq("acme"), uniq("globex"), uniq("small")
    api = make_api(Quotas(default_max_active=2, per_tenant={small: 1}), uniq("q"))
    assert (await start(api, acme)).status_code == 201
    assert (await start(api, acme)).status_code == 201
    assert (await start(api, acme)).status_code == 429
    assert (await start(api, globex)).status_code == 201  # another tenant: unaffected
    assert (await start(api, small)).status_code == 201
    assert (await start(api, small)).status_code == 429  # the per-tenant limit applies


async def test_unknown_agent_is_404_and_takes_no_quota(make_api):
    tenant = uniq("acme")
    api = make_api(Quotas(default_max_active=1), uniq("q"))
    assert (await start(api, tenant, agent="nope")).status_code == 404
    assert (await start(api, tenant)).status_code == 201


async def test_concurrent_starts_cannot_squeeze_past_the_quota(make_api):
    tenant = uniq("acme")
    api = make_api(Quotas(default_max_active=2), uniq("q"))
    codes = sorted(r.status_code for r in await asyncio.gather(*(start(api, tenant) for _ in range(8))))
    assert codes == [201, 201] + [429] * 6  # the check and the start are one step per tenant


async def test_a_tenant_id_that_could_alter_the_quota_query_is_refused(make_api):
    api = make_api(Quotas(default_max_active=1), uniq("q"))
    for bad in ('acme" OR TenantId != "x', "acme space", "a" * 65):
        r = await api.post("/sessions", json={"agent_id": "asker", "message": "x"}, headers={"X-Tenant": bad, "X-User": "u1"})
        assert r.status_code == 422, bad


@pytest.mark.parametrize("how", ["finished", "stopped", "expired", "crashed"])
async def test_a_quota_slot_is_freed_however_the_session_ends(env, tmp_path, how):
    """"crashed" is a session whose workflow fails (its model asks for an action that does not exist)."""
    async with System(env, tmp_path, uniq("q"), quotas=Quotas(default_max_active=1)) as s:
        agent = {"finished": "asker", "stopped": "asker", "expired": "asker-short", "crashed": "broken"}[how]
        sid = await s.start(agent)
        if how != "crashed":  # a crashed session is over before anyone can look
            assert (await start(s.api, s.tenant, "u1", "asker")).status_code == 429  # the slot is taken
        if how == "finished":
            await wait_until(lambda: s._is(sid, 0))
            await s.post(sid, "replies", {"step": 0, "text": "yes"})
        elif how == "stopped":
            await wait_until(lambda: s._is(sid, 0))
            await s.post(sid, "stop")
        # expired: nobody answers; the 2 s waiting timer runs out. crashed: nothing to do.
        await wait_until(lambda: has_ended(s, sid), timeout=30)
        assert await status_of(s, sid) == {"finished": "finished", "stopped": "stopped", "expired": "expired", "crashed": "failed"}[how]
        # The count comes from the server's visibility store, which lags a moment behind the end.
        async def slot_is_free():
            return (await start(s.api, s.tenant, "u1", "asker")).status_code == 201

        await wait_until(slot_is_free, timeout=15)


async def test_quota_slot_is_freed_when_a_session_finishes(env, make_api, tmp_path):
    tenant, queue = uniq("acme"), uniq("q")
    api = make_api(Quotas(default_max_active=1), queue)
    first = await start(api, tenant)
    assert first.status_code == 201
    assert (await start(api, tenant)).status_code == 429
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")))
    async with Worker(env.client, task_queue=queue, workflows=[AgentSession], activities=acts.all):
        await env.client.get_workflow_handle(first.json()["session_id"]).result()

        async def slot_is_free():  # the count lags a moment behind the end
            return (await start(api, tenant)).status_code == 201

        await wait_until(slot_is_free, timeout=15)


# ---------------------------------------------------------------- step 5: human, messages, stop

from temporalio.client import WorkflowUpdateFailedError
from temporalio.service import RPCError, RPCStatusCode

from shared.contract import RejectUpdate, ReplyUpdate
from tests.helpers import System, outcome, start, wait_until


async def test_reply_for_the_open_step_wakes_the_session(env, tmp_path):
    async with System(env, tmp_path, "q-s5-a") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        await wait_until(lambda: s.notifier.sent())  # the step opens just before the notification goes out
        assert s.notifier.sent() == [f"{sid}:0"]  # notified once, and no activity is holding a worker
        r = await s.post(sid, "replies", {"step": 0, "text": "yes"})
        assert r.status_code == 202
        result = await outcome(s.handle(sid))
        assert result.status == "finished"
        assert {"role": "human", "step": 0, "content": "yes"} in result.history


async def refused(call) -> str:
    """Runs an update that must not be taken. Returns "NotOpenStep" if the workflow's validator refused
    it, or "ended" if the session had already ended (an earlier answer can end it before this one
    arrives; both mean "not taken")."""
    try:
        await call
    except WorkflowUpdateFailedError as e:
        return e.cause.type
    except RPCError as e:
        assert e.status == RPCStatusCode.NOT_FOUND, e
        return "ended"
    raise AssertionError("the update was taken")


async def test_reply_for_another_step_and_a_duplicate_are_refused_by_the_validator(env, tmp_path):
    async with System(env, tmp_path, "q-s5-b") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        wrong = await s.post(sid, "replies", {"step": 7, "text": "wrong"})
        assert wrong.status_code == 409
        # Straight to the workflow, to see what the validator says.
        h = s.handle(sid)
        assert await refused(h.execute_update(AgentSession.reply, ReplyUpdate(3, "other step"))) == "NotOpenStep"
        await h.execute_update(AgentSession.reply, ReplyUpdate(0, "first"))
        assert await refused(h.execute_update(AgentSession.reply, ReplyUpdate(0, "duplicate"))) in ("NotOpenStep", "ended")
        result = await outcome(h)
        humans = [m for m in result.history if m["role"] == "human"]
        assert humans == [{"role": "human", "step": 0, "content": "first"}]


async def test_a_second_reply_through_the_api_is_409_not_silently_dropped(env, tmp_path):
    async with System(env, tmp_path, "q-s5-b2") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        assert (await s.post(sid, "replies", {"step": 0, "text": "first"})).status_code == 202
        assert (await s.post(sid, "replies", {"step": 0, "text": "second"})).status_code == 409


async def test_a_refused_reply_is_answered_at_once_even_while_a_tool_call_is_running(env, tmp_path):
    import time

    async with System(env, tmp_path, "q-s5-b3", tool_delay_s=3.0) as s:
        sid = await s.start("mailer")  # step 0 is a 3 s tool call
        await wait_until(lambda: s.tools.state(f"{sid}:0") == "started")
        t = time.monotonic()
        assert (await s.post(sid, "replies", {"step": 0, "text": "x"})).status_code == 409  # nothing is waiting
        assert time.monotonic() - t < 2.0  # not held until the call ends
        await s.handle(sid).result()


async def test_reply_checks_tenant_and_responder(env, tmp_path):
    async with System(env, tmp_path, "q-s5-c") as s:
        sid = await s.start("asker", user="alice")
        await wait_until(lambda: s._is(sid, 0))
        body = {"step": 0, "text": "x"}
        assert (await s.post(sid, "replies", body, tenant=s.other_tenant, user="alice")).status_code == 404
        assert (await s.post(sid, "replies", body, user="mallory")).status_code == 403
        assert (await s.handle(sid).query(AgentSession.open_step)) == 0  # neither reached the workflow
        assert (await s.post(sid, "replies", body, user="alice")).status_code == 202


async def test_reply_after_the_session_ended_is_gone(env, tmp_path):
    async with System(env, tmp_path, "q-s5-d") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        await s.post(sid, "replies", {"step": 0, "text": "yes"})
        await s.handle(sid).result()
        assert (await s.post(sid, "replies", {"step": 0, "text": "again"})).status_code == 410


async def test_message_during_a_tool_call_is_seen_at_the_next_step_and_does_not_interrupt(env, tmp_path):
    async with System(env, tmp_path, "q-s5-e", tool_delay_s=1.0) as s:
        sid = await s.start("mailer")  # step 0: send_email (slow, not idempotent)
        await wait_until(lambda: s.tools.state(f"{sid}:0") == "started")  # the tool call is in flight
        for _ in range(2):  # the second post has the same id: dropped
            r = await s.post(sid, "messages", {"message_id": "m1", "text": "also check X"})
            assert r.status_code == 202
        result = await outcome(s.handle(sid))

        assert result.status == "finished"
        assert s.tools.ledger.count(f"{sid}:0") == 1  # the call finished normally, once
        kinds = [(m["role"], m.get("step")) for m in result.history]
        assert kinds.index(("tool", 0)) < [m.get("message_id") for m in result.history].index("m1")
        assert [m for m in result.history if m.get("message_id") == "m1"] == [
            {"role": "user", "message_id": "m1", "content": "also check X"}
        ]
        # What the model was shown: step 0 had no message; the step-1 request has it exactly once.
        by_step = {r.step: r for r in s.model.seen}
        assert not any(m.get("message_id") for m in by_step[0].history)
        assert sum(1 for m in by_step[1].history if m.get("message_id") == "m1") == 1


async def test_stop_ends_the_session_at_the_next_step_boundary(env, tmp_path):
    async with System(env, tmp_path, "q-s5-f", tool_delay_s=1.0) as s:
        sid = await s.start("mailer")
        await wait_until(lambda: s.tools.state(f"{sid}:0") == "started")
        assert (await s.post(sid, "stop")).status_code == 202
        result = await outcome(s.handle(sid))
        assert result.status == "stopped"
        assert result.steps == 1  # the in-flight call completed; no further step started
        assert s.tools.ledger.count(f"{sid}:0") == 1
        assert s.tools.ledger.count(f"{sid}:1") == 0


async def test_stop_while_waiting_for_a_human_ends_the_session(env, tmp_path):
    async with System(env, tmp_path, "q-s5-g") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        await s.post(sid, "stop")
        assert (await s.handle(sid).result()).status == "stopped"


async def test_reply_when_no_worker_can_answer_is_503_not_a_hang(env, tmp_path):
    s = System(env, tmp_path, "q-s5-h", request_timeout_s=0.5)  # note: the worker is never started
    sid = await s.start("asker")
    r = await s.post(sid, "replies", {"step": 0, "text": "x"})
    assert r.status_code == 503


async def test_reply_after_the_waiting_timer_expired_is_gone(env, tmp_path):
    async with System(env, tmp_path, "q-s5-i") as s:
        sid = await s.start("asker-short")  # waits 2 s of real time, then expires
        await wait_until(lambda: s._is(sid, 0))
        assert (await s.handle(sid).result()).status == "expired"
        assert (await s.post(sid, "replies", {"step": 0, "text": "too late"})).status_code == 410


async def test_the_agent_version_is_pinned_for_the_session(env, tmp_path):
    import json
    import shutil

    from session_manager.repo.agent_repo import DEFAULT_PATH

    agents = tmp_path / "agents.json"
    shutil.copy(DEFAULT_PATH, agents)
    async with System(env, tmp_path, "q-s5-j", agents_path=agents) as s:
        sid = await s.start("asker")  # step 1 of its script is a lookup
        await wait_until(lambda: s._is(sid, 0))
        data = json.loads(agents.read_text())  # the agent is edited while the session waits
        data["asker"]["1"]["script"][1] = {"do": "tool", "tool": "send_email", "args": {}}
        agents.write_text(json.dumps(data))
        await s.post(sid, "replies", {"step": 0, "text": "yes"})
        result = await outcome(s.handle(sid))
        assert [m["tool"] for m in result.history if m["role"] == "tool"] == ["lookup"]  # the old version



# ---------------------------------------------------------------- human reject

async def test_reject_for_the_open_step_ends_the_session_as_rejected(env, tmp_path):
    async with System(env, tmp_path, "q-rej-a") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        r = await s.post(sid, "rejections", {"step": 0, "reason": "not allowed"})
        assert r.status_code == 202
        result = await outcome(s.handle(sid))
        assert result.status == "rejected"
        assert {"role": "human", "step": 0, "rejected": True, "content": "not allowed"} in result.history
        assert [m for m in result.history if m["role"] == "tool"] == []  # it did not go on to its next step
        assert (await s.post(sid, "rejections", {"step": 0, "reason": "again"})).status_code == 410  # ended


async def test_reject_for_a_step_that_is_not_open_is_refused(env, tmp_path):
    async with System(env, tmp_path, "q-rej-b") as s:
        sid = await s.start("asker")
        await wait_until(lambda: s._is(sid, 0))
        assert (await s.post(sid, "rejections", {"step": 4, "reason": "x"})).status_code == 409
        assert await s.handle(sid).query(AgentSession.open_step) == 0  # still waiting


async def test_the_first_of_reply_and_reject_wins_and_the_other_is_refused(env, tmp_path):
    async with System(env, tmp_path, "q-rej-c") as s:
        replied_first = await s.start("asker")
        rejected_first = await s.start("asker")
        for sid in (replied_first, rejected_first):
            await wait_until(lambda sid=sid: s._is(sid, 0))
        h1, h2 = s.handle(replied_first), s.handle(rejected_first)
        await h1.execute_update(AgentSession.reply, ReplyUpdate(0, "yes"))
        assert await refused(h1.execute_update(AgentSession.reject, RejectUpdate(0, "too late"))) in ("NotOpenStep", "ended")
        await h2.execute_update(AgentSession.reject, RejectUpdate(0, "no"))
        assert await refused(h2.execute_update(AgentSession.reject, RejectUpdate(0, "no again"))) in ("NotOpenStep", "ended")
        assert await refused(h2.execute_update(AgentSession.reply, ReplyUpdate(0, "too late"))) in ("NotOpenStep", "ended")
        assert (await h1.result()).status == "finished"
        result = await outcome(h2)
        assert result.status == "rejected"
        assert [m["content"] for m in result.history if m.get("rejected")] == ["no"]


# ---------------------------------------------------------------- status endpoint

async def status_of(s, sid, tenant=None, user="u1"):
    r = await s.api.get(f"/sessions/{sid}", headers={"X-Tenant": tenant or s.tenant, "X-User": user})
    assert r.status_code == 200, r.text
    assert r.json()["session_id"] == sid
    return r.json()["status"]


async def counters_of(s, sid):
    r = await s.api.get(f"/sessions/{sid}", headers={"X-Tenant": s.tenant, "X-User": "u1"})
    return r.json()["counters"]


async def has_ended(s, sid) -> bool:
    return await status_of(s, sid) != "running"


async def test_status_says_how_each_session_ended(env, tmp_path):
    async with System(env, tmp_path, "q-stat-a") as s:
        waiting = await s.start("asker")
        await wait_until(lambda: s._is(waiting, 0))
        assert await status_of(s, waiting) == "running"  # waiting for a human is still running

        await s.post(waiting, "replies", {"step": 0, "text": "yes"})
        await s.handle(waiting).result()
        assert await status_of(s, waiting) == "finished"

        stopped, rejected = await s.start("asker"), await s.start("asker")
        for sid in (stopped, rejected):
            await wait_until(lambda sid=sid: s._is(sid, 0))
        await s.post(stopped, "stop")
        await s.post(rejected, "rejections", {"step": 0, "reason": "no"})
        for sid in (stopped, rejected):
            await wait_until(lambda sid=sid: has_ended(s, sid))
        assert await status_of(s, stopped) == "stopped"
        assert await status_of(s, rejected) == "rejected"

        capped = await s.start("poison")  # loops until its step cap
        await wait_until(lambda: has_ended(s, capped))
        assert await status_of(s, capped) == "step_cap"

        failed = await s.start("broken")  # its model asks for an action the workflow does not know
        await wait_until(lambda: has_ended(s, failed))
        assert await status_of(s, failed) == "failed"


async def test_status_expired(env, tmp_path):
    async with System(env, tmp_path, "q-stat-b") as s:
        sid = await s.start("asker-short")  # waiting timer 2 s, real time
        await wait_until(lambda: has_ended(s, sid), timeout=30)
        assert await status_of(s, sid) == "expired"


async def test_status_timed_out(env, tmp_path):
    async with System(env, tmp_path, "q-stat-c", tool_delay_s=0.5) as s:
        sid = await s.start("runaway")  # busy past its 5 s lifetime limit
        await wait_until(lambda: has_ended(s, sid), timeout=60)
        assert await status_of(s, sid) == "timed_out"


async def test_status_is_for_the_sessions_tenant_only(env, tmp_path):
    async with System(env, tmp_path, "q-stat-d") as s:
        sid = await s.start("asker", user="alice")
        assert await status_of(s, sid, user="bob") == "running"  # another user of the tenant
        other = await s.api.get(f"/sessions/{sid}", headers={"X-Tenant": s.other_tenant, "X-User": "alice"})
        assert other.status_code == 404
        missing = await s.api.get("/sessions/nope", headers={"X-Tenant": s.tenant, "X-User": "alice"})
        assert missing.status_code == 404


async def test_status_includes_the_call_counters_while_running_and_after(env, tmp_path):
    async with System(env, tmp_path, "q-cnt-b") as s:
        sid = await s.start("asker")  # ask_human, lookup, finish
        await wait_until(lambda: s._is(sid, 0))
        running = await counters_of(s, sid)
        assert (running["model_calls"], running["tool_calls"]) == (1, 0)
        await s.post(sid, "replies", {"step": 0, "text": "yes"})
        await s.handle(sid).result()
        done = await counters_of(s, sid)
        assert done == {"model_calls": 3, "tool_calls": 1, "tool_denied": 0, "tool_outcome_unknown": 0,
                        "tool_errors": 0, "audit_unavailable": 0, "tool_calls_by_tool": {"lookup": 1}}


async def test_counters_are_still_there_for_a_session_that_timed_out(env, tmp_path):
    async with System(env, tmp_path, "q-cnt-c", tool_delay_s=0.5) as s:
        sid = await s.start("runaway")  # killed by its lifetime limit
        await wait_until(lambda: has_ended(s, sid), timeout=60)
        assert await status_of(s, sid) == "timed_out"
        assert (await counters_of(s, sid))["model_calls"] >= 2  # it ran for a while first


async def test_counters_are_null_when_no_worker_can_answer_but_the_status_still_is(env, tmp_path):
    s = System(env, tmp_path, "q-cnt-d", request_timeout_s=0.5)  # the worker is never started
    sid = await s.start("asker")
    r = await s.api.get(f"/sessions/{sid}", headers={"X-Tenant": s.tenant, "X-User": "u1"})
    assert r.status_code == 200
    assert r.json() == {"session_id": sid, "status": "running", "counters": None}


# ---------------------------------------------------------------- start fails ambiguously

class StartsThenFails:
    """The engine under test, wrapped so that the server starts the session but the caller sees a failure:
    the response was lost (`error`), or the request was cancelled while waiting for it (`stall`)."""

    def __init__(self, real, how: str):
        self._real, self._how = real, how

    async def start(self, session_id, tenant, user, agent, message):
        await self._real.start(session_id, tenant, user, agent, message)  # it really started on the server
        if self._how == "unknown":
            raise StartOutcomeUnknown(session_id)
        if self._how == "timeout":
            raise asyncio.TimeoutError()
        await asyncio.sleep(30)  # "stall": the caller gives up and cancels before this ends

    def __getattr__(self, name):
        return getattr(self._real, name)


@pytest.mark.parametrize("how", ["unknown", "timeout", "cancelled"])
async def test_a_start_that_succeeded_on_the_server_but_failed_for_the_client_still_counts_and_is_reachable(env, tmp_path, how):
    queue, tenant = uniq("q"), uniq("acme")
    engine = TemporalClient(env.client, queue, request_timeout_s=0.5)  # no worker runs: counters time out fast
    manager = SessionManager(StartsThenFails(engine, "stall" if how == "cancelled" else how), Quotas(default_max_active=1))
    api = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(manager)), base_url="http://api")
    headers = {"X-Tenant": tenant, "X-User": "u1"}
    body = {"agent_id": "asker", "message": "x"}

    session_id = None
    if how == "unknown":
        r = await api.post("/sessions", json=body, headers=headers)
        assert r.status_code == 202  # accepted, outcome unknown: not an error the client must retry blindly
        assert r.json()["status"] == "unknown"
        session_id = r.json()["session_id"]
    elif how == "timeout":
        with pytest.raises(asyncio.TimeoutError):  # an unclassified failure: the API has no session id to give
            await api.post("/sessions", json=body, headers=headers)
    else:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(api.post("/sessions", json=body, headers=headers), timeout=1.0)

    # The session exists on the server whatever the client saw, so it counts against the quota ...
    assert await engine.count_running(tenant) == 1
    assert (await api.post("/sessions", json=body, headers=headers)).status_code == 429  # the slot is taken
    # ... and it is reachable: ownership is on the workflow, so the manager can find it.
    found = [wid async for wid in _ids(env, tenant)]
    assert len(found) >= 1
    if session_id is None:
        session_id = found[0]
    r = await api.get(f"/sessions/{session_id}", headers=headers)
    assert r.status_code == 200 and r.json()["status"] == "running"
    assert (await api.post(f"/sessions/{session_id}/stop", headers=headers)).status_code == 202


async def _ids(env, tenant):
    async for w in env.client.list_workflows(f'TenantId = "{tenant}"'):
        yield w.id


async def test_the_hard_backstop_ends_a_session_that_nothing_is_running(env):
    """No worker runs, so the workflow cannot enforce its own limit. Temporal's execution timeout, set
    a little longer than the limit (here 5 s + 1 s), still ends it, and the status says so."""
    queue, tenant = uniq("q"), uniq("acme")
    engine = TemporalClient(env.client, queue, request_timeout_s=0.5, backstop_margin_s=1.0)
    api = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(SessionManager(engine, Quotas(default_max_active=5)))), base_url="http://api")
    headers = {"X-Tenant": tenant, "X-User": "u1"}
    r = await api.post("/sessions", json={"agent_id": "runaway", "message": "x"}, headers=headers)  # limit 5 s
    sid = r.json()["session_id"]

    async def ended():
        return (await api.get(f"/sessions/{sid}", headers=headers)).json()["status"] != "running"

    await wait_until(ended, timeout=30)
    assert (await api.get(f"/sessions/{sid}", headers=headers)).json()["status"] == "timed_out"


# ---------------------------------------------------------------- status of a session with a large history

async def test_a_large_conversation_stays_in_the_log_and_out_of_temporal_and_the_status(env, tmp_path):
    import json

    from temporalio.api.enums.v1 import EventType
    from temporalio.converter import DataConverter

    from tests.helpers import conversation

    from session_manager.repo.agent_repo import DEFAULT_PATH

    agents = tmp_path / "agents.json"
    data = json.loads(DEFAULT_PATH.read_text())
    blob = "x" * 500  # each step puts this in the conversation (in the model's action)
    data["bulky"] = {"1": {"tools": ["lookup"], "grants": ["read"], "step_cap": 100,
                           "script": [{"do": "tool", "tool": "lookup", "args": {"blob": blob}}] * 50 + [{"do": "finish"}]}}
    agents.write_text(json.dumps(data))

    async with System(env, tmp_path, uniq("q"), agents_path=agents) as s:
        sid = await s.start("bulky")
        await wait_until(lambda: has_ended(s, sid), timeout=60)

        assert len(json.dumps(conversation(sid))) > 20_000  # a conversation of tens of kilobytes, in the session log ...

        # ... and none of it travels through Temporal: the model activity is given the same small input at the last step as at the
        # first (it reads its context from the log itself), where passing the history on would have made each call bigger than the last.
        sizes = []
        async for event in s.handle(sid).fetch_history_events():
            if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED and event.activity_task_scheduled_event_attributes.activity_type.name == "call_model":
                sizes.append(sum(len(p.data) for p in event.activity_task_scheduled_event_attributes.input.payloads))
        assert len(sizes) == 51 and max(sizes) - min(sizes) < 10

        result = await s.handle(sid).result()
        [payload] = await DataConverter.default.encode([result])
        assert len(payload.data) < 2_000  # ... and the workflow's result is still tiny: no history in it

        r = await s.api.get(f"/sessions/{sid}", headers={"X-Tenant": s.tenant, "X-User": "u1"})
        assert r.status_code == 200
        assert r.json()["status"] == "finished"
        assert r.json()["counters"]["tool_calls"] == 50


async def test_list_sessions__is_tenant_scoped(make_api):
    # No worker runs, so every session stays running.
    acme, globex = uniq("acme"), uniq("globex")
    api = make_api(Quotas(default_max_active=5), uniq("q"))
    mine = [(await start(api, acme)).json()["session_id"] for _ in range(2)]
    other = (await start(api, globex)).json()["session_id"]
    h = {"X-Tenant": acme, "X-User": "u1"}
    listed = {s["session_id"]: s for s in (await api.get("/sessions", headers=h)).json()["sessions"]}
    for _ in range(50):  # visibility is updated a moment after a start
        if set(listed) == set(mine):
            break
        await asyncio.sleep(0.1)
        listed = {s["session_id"]: s for s in (await api.get("/sessions", headers=h)).json()["sessions"]}
    assert set(listed) == set(mine) and other not in listed
    assert all(s["status"] == "running" and s["started_by"] == "u1" for s in listed.values())


async def test_a_session_id_cannot_be_started_twice_even_after_the_first_session_ended(env, tmp_path):
    from temporalio.exceptions import WorkflowAlreadyStartedError

    from agent_executor.activities import Activities as _Activities
    from agent_executor.workflow import AgentSession as _AgentSession
    from shared.agent import AgentVersion
    from shared.contract import SessionInput

    s_id = uniq("reuse")
    acts = _Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")))
    agent = AgentVersion("a", 1, [], [], 5, [{"do": "finish"}])
    async with Worker(env.client, task_queue="q-reuse", workflows=[_AgentSession], activities=acts.all):
        from session_manager.client.temporal_client import TemporalClient as _Client

        client = _Client(env.client, "q-reuse")
        await client.start(s_id, uniq("t"), "u1", agent, "go")
        await env.client.get_workflow_handle(s_id).result()  # the session is over
        with pytest.raises(WorkflowAlreadyStartedError):
            await client.start(s_id, uniq("t"), "u1", agent, "go")  # the same id again: refused, not run
