import asyncio
import uuid
from dataclasses import dataclass
from datetime import timedelta

import httpx
from temporalio.worker import Worker

from agent_scheduler_temporal.activities import Activities
from agent_scheduler_temporal.agent_store import DEFAULT_PATH, load_agent
from agent_scheduler_temporal.api import create_app
from agent_scheduler_temporal.models import ReplyUpdate, SessionInput
from agent_scheduler_temporal.notifier import FakeNotifier
from agent_scheduler_temporal.sandbox import FakeSandboxController
from agent_scheduler_temporal.scripted_model import ScriptedModel
from agent_scheduler_temporal.session_manager import Quotas, SessionManager
from agent_scheduler_temporal.temporal_engine import BACKSTOP_MARGIN_S, TemporalEngine
from agent_scheduler_temporal.tool_service import ToolService
from agent_scheduler_temporal.tools import FakeTools
from agent_scheduler_temporal.workflow import AgentSession


@dataclass
class Outcome:
    """A finished session as the tests look at it: the workflow's small result plus its history, which
    the workflow no longer returns (it is read by query, from a worker, so call this while one runs)."""

    status: str
    steps: int
    continued: int
    counters: object
    history: list


async def outcome(handle) -> Outcome:
    result = await handle.result()
    history = await handle.query(AgentSession.history)
    return Outcome(result.status, result.steps, result.continued, result.counters, history)


async def wait_until(check, timeout=20.0, interval=0.05):
    """Polls an async or sync condition; fails the test on timeout instead of hanging."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        value = check()
        if asyncio.iscoroutine(value):
            value = await value
        if value:
            return value
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(interval)


from temporalio.api.enums.v1 import EventType
from temporalio.converter import DataConverter


async def model_inputs(handle) -> list[dict]:
    """What the model was shown, read from the workflow's recorded history (works across processes)."""
    inputs = []
    async for event in handle.fetch_history_events():
        if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
            attrs = event.activity_task_scheduled_event_attributes
            if attrs.activity_type.name == "call_model":
                [req] = await DataConverter.default.decode(attrs.input.payloads)
                inputs.append(req)
    return inputs


def start(api, tenant, user="u1", agent="researcher"):
    return api.post("/sessions", json={"agent_id": agent, "message": "hi"}, headers={"X-Tenant": tenant, "X-User": user})


class System:
    """A manager + API + in-process worker over one tmp dir, with an inspectable model."""

    def __init__(self, env, tmp_path, task_queue, tool_delay_s=0.0, quotas=None, worker_options=None,
                 agents_path=None, request_timeout_s=5.0):
        self.env = env
        self.task_queue = task_queue
        self.tools = ToolService(str(tmp_path / "t.db"), tools=FakeTools(delay_s=tool_delay_s))
        self.notifier = FakeNotifier(str(tmp_path / "n.db"))
        self.model = ScriptedModel(record=True)
        self.sandbox = FakeSandboxController(str(tmp_path / "s.db"))
        acts = Activities(self.tools, self.sandbox, self.notifier, self.model)
        self.worker = Worker(env.client, task_queue=task_queue, workflows=[AgentSession], activities=acts.all, **(worker_options or {}))
        self.tenant = f"t-{uuid.uuid4().hex[:8]}"  # unique: the dev server is shared by many tests
        self.other_tenant = self.tenant + "-other"
        self.agents_path = agents_path or DEFAULT_PATH
        engine = TemporalEngine(env.client, task_queue, request_timeout_s)
        manager = SessionManager(engine, quotas or Quotas(default_max_active=50), agents_path=self.agents_path)
        self.api = httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app(manager)), base_url="http://api")

    async def __aenter__(self):
        await self.worker.__aenter__()
        return self

    async def __aexit__(self, *exc):
        await self.worker.__aexit__(*exc)

    async def start(self, agent, tenant=None, user="u1") -> str:
        """Start through the manager and API. Needs the dev server: the manager keeps its state in
        search attributes, which the time-skipping test server does not have."""
        r = await start(self.api, tenant or self.tenant, user, agent)
        assert r.status_code == 201, r.text
        return r.json()["session_id"]

    # The time-skipping server has no search attributes, so tests that need skipped time start the
    # workflow directly (the same input the engine builds) and answer it directly.
    async def start_direct(self, agent_name: str, version: int = 1) -> str:
        sid = f"direct-{uuid.uuid4().hex[:8]}"
        agent = load_agent(agent_name, version, self.agents_path)
        await self.env.client.start_workflow(
            AgentSession.run, SessionInput(sid, self.tenant, agent, "go"), id=sid, task_queue=self.task_queue,
            execution_timeout=timedelta(seconds=agent.active_limit_s + BACKSTOP_MARGIN_S),  # as the engine sets it
        )
        return sid

    async def reply_direct(self, sid: str, step: int, text: str) -> None:
        await self.handle(sid).execute_update(AgentSession.reply, ReplyUpdate(step, text))

    async def stop_direct(self, sid: str) -> None:
        await self.handle(sid).signal(AgentSession.stop)

    async def skip(self, seconds: float):
        """Jump the test server's clock. Needed because the manager starts the workflow, and time
        skipping only unlocks by itself for the handle that start_workflow returned."""
        await self.env.sleep(seconds)

    def handle(self, sid):
        return self.env.client.get_workflow_handle_for(AgentSession.run, sid)

    async def idle(self, sid) -> bool:
        """True when the session has no activity running, i.e. it holds no worker."""
        return not (await self.handle(sid).describe()).raw_description.pending_activities

    async def _is(self, sid, step):
        return await self.handle(sid).query(AgentSession.open_step) == step

    def post(self, sid, path, body=None, tenant=None, user="u1"):
        return self.api.post(f"/sessions/{sid}/{path}", json=body, headers={"X-Tenant": tenant or self.tenant, "X-User": user})


