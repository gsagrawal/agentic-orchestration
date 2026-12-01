"""The session manager and API run against an in-memory SessionEngine: no Temporal anywhere.

This is what the engine interface is for. If these tests ever need Temporal, the manager has
started depending on it again.
"""
import httpx
import pytest

from session_manager.handler.routes import create_app
from session_manager.service.engine import EngineUnavailable, NotOpenStep, SessionEnded, SessionStatus, SessionSummary, StartOutcomeUnknown
from session_manager.service.manager import Quotas, SessionManager


class InMemoryEngine:
    """FAKED engine: sessions are dict entries; tests flip their state by hand."""

    def __init__(self):
        self.sessions: dict[str, dict] = {}
        self.fail_start = False
        self.unreachable = False

    async def start(self, session_id, tenant, user, agent, message):
        if self.fail_start:
            raise RuntimeError("engine down")
        self.sessions[session_id] = {
            "status": SessionStatus.RUNNING, "open_step": None, "agent": agent, "log": [], "tenant": tenant, "user": user,
        }

    async def count_running(self, tenant):
        return sum(1 for s in self.sessions.values() if s["tenant"] == tenant and s["status"] == SessionStatus.RUNNING)

    async def list_sessions(self, tenant, limit):
        mine = [(i, s) for i, s in self.sessions.items() if s["tenant"] == tenant]
        return [SessionSummary(i, s["user"], s["status"]) for i, s in reversed(mine)][:limit]

    async def owner(self, session_id):
        s = self.sessions.get(session_id)
        return (s["tenant"], s["user"]) if s else None

    async def status(self, session_id):
        return self.sessions[session_id]["status"] if session_id in self.sessions else SessionStatus.NOT_FOUND

    def _answerable(self, session_id, step):
        """What the real engine's validator and error mapping do, in a dict."""
        if self.unreachable:
            raise EngineUnavailable("no answer")
        session = self.sessions[session_id]
        if session["status"] != SessionStatus.RUNNING:
            raise SessionEnded(session_id)
        if session["open_step"] != step:
            raise NotOpenStep(f"step {step} is not the open step")

    async def reply(self, session_id, step, text):
        self._answerable(session_id, step)
        self.sessions[session_id]["log"].append(("reply", step, text))

    async def reject(self, session_id, step, reason):
        self._answerable(session_id, step)
        self.sessions[session_id]["log"].append(("reject", step, reason))

    async def counters(self, session_id):
        return self.sessions[session_id].get("counters")

    async def message(self, session_id, message_id, text):
        self.sessions[session_id]["log"].append(("message", message_id, text))

    async def stop(self, session_id):
        self.sessions[session_id]["log"].append(("stop",))


@pytest.fixture
def engine():
    e = InMemoryEngine()
    return e


@pytest.fixture
def api(engine):
    manager = SessionManager(engine, Quotas(default_max_active=2))
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(manager)), base_url="http://api")


def H(tenant="acme", user="u1"):
    return {"X-Tenant": tenant, "X-User": user}


async def start(api, tenant="acme", user="u1", agent="asker"):
    return await api.post("/sessions", json={"agent_id": agent, "message": "hi"}, headers=H(tenant, user))


async def test_quota_is_per_tenant_and_a_slot_is_freed_when_the_engine_says_the_session_ended(api, engine):
    first = (await start(api)).json()["session_id"]
    await start(api)
    assert (await start(api)).status_code == 429
    assert (await start(api, "globex")).status_code == 201  # another tenant is unaffected
    engine.sessions[first]["status"] = SessionStatus.FINISHED
    assert (await start(api)).status_code == 201


async def test_the_agent_version_is_handed_to_the_engine(api, engine):
    sid = (await start(api, agent="asker")).json()["session_id"]
    assert engine.sessions[sid]["agent"].agent_id == "asker"


async def test_a_failed_start_gives_the_quota_slot_back(api, engine):
    engine.fail_start = True
    with pytest.raises(RuntimeError):
        await start(api)
    engine.fail_start = False
    assert (await start(api)).status_code == 201 and (await start(api)).status_code == 201


async def test_reply_message_and_stop_reach_the_engine_only_when_allowed(api, engine):
    sid = (await start(api, user="alice")).json()["session_id"]
    engine.sessions[sid]["open_step"] = 3
    body = {"step": 3, "text": "yes"}

    def post(path, payload=None, **who):
        return api.post(f"/sessions/{sid}/{path}", json=payload, headers=H(**who))

    assert (await post("replies", body, tenant="globex", user="alice")).status_code == 404
    assert (await post("replies", body, user="mallory")).status_code == 403
    assert (await post("replies", {"step": 9, "text": "x"}, user="alice")).status_code == 409
    reject = {"step": 3, "reason": "no"}
    assert (await post("rejections", reject, tenant="globex", user="alice")).status_code == 404
    assert (await post("rejections", reject, user="mallory")).status_code == 403
    assert (await post("rejections", {"step": 9, "reason": "no"}, user="alice")).status_code == 409
    assert engine.sessions[sid]["log"] == []  # nothing got through

    assert (await post("replies", body, user="alice")).status_code == 202
    assert (await post("messages", {"message_id": "m1", "text": "hi"}, user="alice")).status_code == 202
    assert (await post("rejections", reject, user="alice")).status_code == 202
    assert (await post("stop", None, user="alice")).status_code == 202
    assert engine.sessions[sid]["log"] == [("reply", 3, "yes"), ("message", "m1", "hi"), ("reject", 3, "no"), ("stop",)]


async def test_ended_session_is_gone_and_unreachable_engine_is_503(api, engine):
    sid = (await start(api)).json()["session_id"]
    engine.sessions[sid]["open_step"] = 0
    engine.unreachable = True
    assert (await api.post(f"/sessions/{sid}/replies", json={"step": 0, "text": "x"}, headers=H())).status_code == 503
    engine.unreachable = False
    engine.sessions[sid]["status"] = SessionStatus.FINISHED
    assert (await api.post(f"/sessions/{sid}/stop", headers=H())).status_code == 410
    assert (await api.post(f"/sessions/{sid}/rejections", json={"step": 0, "reason": "x"}, headers=H())).status_code == 410


async def test_status_endpoint_reports_what_the_engine_says_to_the_sessions_tenant(api, engine):
    sid = (await start(api, user="alice")).json()["session_id"]

    def get(**who):
        return api.get(f"/sessions/{sid}", headers=H(**who))

    assert (await get(user="alice")).json() == {"session_id": sid, "status": "running", "counters": None}
    engine.sessions[sid]["counters"] = {"model_calls": 2, "tool_calls": 1}
    assert (await get(user="alice")).json()["counters"] == {"model_calls": 2, "tool_calls": 1}
    for status in (SessionStatus.REJECTED, SessionStatus.TIMED_OUT, SessionStatus.FAILED):
        engine.sessions[sid]["status"] = status
        assert (await get(user="bob")).json()["status"] == status.value  # any user of the tenant may look
    assert (await get(tenant="globex")).status_code == 404
    assert (await api.get("/sessions/unknown", headers=H())).status_code == 404


async def test_a_session_the_engine_no_longer_knows_is_simply_unknown(api, engine):
    sid = (await start(api)).json()["session_id"]
    del engine.sessions[sid]  # the manager keeps no record, so there is nothing left to disagree
    assert (await api.get(f"/sessions/{sid}", headers=H())).status_code == 404


async def test_an_unknown_start_outcome_is_202_with_the_session_id_and_the_session_is_reachable(api, engine):
    real_start = engine.start

    async def lost_response(session_id, *args):
        await real_start(session_id, *args)  # the session is started ...
        raise StartOutcomeUnknown(session_id)  # ... but the caller is told it could not tell

    engine.start = lost_response
    r = await start(api)
    assert r.status_code == 202
    sid = r.json()["session_id"]
    assert r.json()["status"] == "unknown"
    assert (await api.get(f"/sessions/{sid}", headers=H())).json()["status"] == "running"
    assert (await start(api)).status_code == 202 and (await start(api)).status_code == 429  # it counted


async def test_list_sessions_shows_only_the_callers_tenant_newest_first_and_honours_limit():
    engine = InMemoryEngine()
    api = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(SessionManager(engine, Quotas(default_max_active=10)))), base_url="http://api")
    ids = []
    for tenant, user in [("acme", "ann"), ("acme", "bob"), ("globex", "gus"), ("acme", "ann")]:
        r = await api.post("/sessions", headers={"X-Tenant": tenant, "X-User": user}, json={"agent_id": "researcher", "message": "go"})
        ids.append(r.json()["session_id"])
    engine.sessions[ids[0]]["status"] = SessionStatus.FINISHED
    h = {"X-Tenant": "acme", "X-User": "ann"}
    body = (await api.get("/sessions", headers=h)).json()["sessions"]
    assert [s["session_id"] for s in body] == [ids[3], ids[1], ids[0]]  # not globex's; newest first
    assert [(s["started_by"], s["status"]) for s in body] == [("ann", "running"), ("bob", "running"), ("ann", "finished")]
    assert len((await api.get("/sessions?limit=2", headers=h)).json()["sessions"]) == 2
    assert (await api.get("/sessions?limit=0", headers=h)).status_code == 422
    assert (await api.get("/sessions", headers={"X-Tenant": "bad tenant!", "X-User": "x"})).status_code == 422
