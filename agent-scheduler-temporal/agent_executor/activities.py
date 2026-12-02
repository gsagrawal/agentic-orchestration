"""Activities: every call to the outside. The workflow decides; these do.

Component: agent-executor (the worker process hosts these next to the workflow).
Activities hold no secrets. The model, sandbox and tool service are injected.
"""
import asyncio
from datetime import datetime, timezone

from temporalio import activity
from temporalio.exceptions import ApplicationError

from agent_executor.models import HEARTBEAT_INTERVAL_S, HumanRequest, ModelRequest, SessionEnd, ToolCall
from fakes.notifier import FakeNotifier
from fakes.sandbox import FakeSandboxController
from fakes.scripted_model import ScriptedModel
from agent_executor.session_log.models import (
    Entry, Kind, ModelReplyPayload, SessionClosed, StaleAttempt as LogStaleAttempt, ToolRequestPayload, ToolResultPayload, check_id,
)
from agent_executor.session_log.store import SessionLog
from tool_service.service import StaleAttempt, ToolService, UnknownTool


def _consume(future: asyncio.Future) -> None:
    """Mark a finished future's outcome as seen, so an abandoned tool call does not log a warning."""
    if not future.cancelled():
        future.exception()


class Activities:
    def __init__(
        self,
        tool_service: ToolService,
        sandbox: FakeSandboxController,
        notifier: FakeNotifier | None = None,
        model: ScriptedModel | None = None,
        session_log: SessionLog | None = None,
    ):
        self._tools = tool_service
        self._sandbox = sandbox
        self._notifier = notifier or FakeNotifier(tool_service.path + ".notifier")
        self._model = model or ScriptedModel()
        self._session_log = session_log  # None: the executor runs without a session log

    @activity.defn
    async def call_model(self, req: ModelRequest) -> dict:
        if self._session_log is None:
            return self._model.call(req)
        self._require_ids(req.tenant, req.session_id)
        # A retry (after a crash) finds the reply the first attempt stored and does not call the model again.
        stored = await self._session_log.get(req.tenant, req.session_id, req.step, Kind.MODEL_REPLY)
        if stored is None:
            action = self._model.call(req)
            stored = await self._append(Entry(
                req.tenant, req.session_id, req.step, Kind.MODEL_REPLY, activity.info().attempt, ModelReplyPayload(action=action)))
        return stored.payload.action

    @activity.defn
    async def close_session_log(self, end: SessionEnd) -> None:
        if self._session_log is not None:
            self._require_ids(end.tenant, end.session_id)
            await self._session_log.close_session(end.tenant, end.session_id, datetime.now(timezone.utc))

    @activity.defn
    async def ensure_sandbox(self, session_id: str) -> bool:
        return await asyncio.to_thread(self._sandbox.ensure, session_id)  # SQLite: keep it off the event loop

    @activity.defn
    async def stop_sandbox(self, session_id: str) -> None:
        await asyncio.to_thread(self._sandbox.stop, session_id)

    @activity.defn
    async def run_tool(self, call: ToolCall) -> dict:
        """At-least-once. The key is session id + step; the attempt is Temporal's attempt number,
        which rises on every retry, so the tool service can fence an older attempt."""
        key = f"{call.session_id}:{call.step}"
        attempt = activity.info().attempt
        if self._session_log is not None:
            self._require_ids(call.tenant, call.session_id)
            done = await self._session_log.get(call.tenant, call.session_id, call.step, Kind.TOOL_RESULT)
            if done is not None:  # an earlier attempt finished and stored the result: do not touch the tool again
                return {"status": done.payload.status, "value": done.payload.value}
            # Before the effect: the record that the call was attempted. It is not what stops a double execution (the
            # idempotency key at the tool service is, as before); a request with no result after a crash is the log's
            # evidence that the effect may have happened.
            await self._append(Entry(
                call.tenant, call.session_id, call.step, Kind.TOOL_REQUEST, attempt,
                ToolRequestPayload(tool=call.tool, args=call.args, key=key)))
        try:
            # The tool service is blocking (SQLite, sleep): keep it off the event loop, and
            # heartbeat from the loop while it runs so Temporal can tell this worker is alive.
            running = asyncio.ensure_future(asyncio.to_thread(self._tools.execute, key, attempt, call.tool, call.args))
            while True:
                done, _ = await asyncio.wait({running}, timeout=HEARTBEAT_INTERVAL_S)
                if done:
                    result = running.result()
                    break
                activity.heartbeat()
        except StaleAttempt as e:
            # A newer attempt owns this key. Retrying this one can never help.
            raise ApplicationError(str(e), type="StaleAttempt", non_retryable=True)
        except UnknownTool as e:
            raise ApplicationError(f"no metadata for tool {e}", type="UnknownTool", non_retryable=True)
        except asyncio.CancelledError:
            running.add_done_callback(_consume)  # the thread cannot be interrupted; let it finish quietly
            raise
        outcome = {"status": result.status, "value": result.value}
        if self._session_log is not None:
            stored = await self._append(Entry(
                call.tenant, call.session_id, call.step, Kind.TOOL_RESULT, attempt, ToolResultPayload(status=result.status, value=result.value)))
            outcome = {"status": stored.payload.status, "value": stored.payload.value}
        return outcome

    @activity.defn
    async def request_human(self, req: HumanRequest) -> bool:
        """Sends the notification once per (session, step); a retry finds the key and sends nothing."""
        return await asyncio.to_thread(self._notifier.notify, f"{req.session_id}:{req.step}", req.question)

    @activity.defn
    async def mark_expired(self, session_id: str) -> None:
        await asyncio.to_thread(self._notifier.expire, session_id)

    async def close(self) -> None:
        """Releases the session log's connections (called when the worker shuts down)."""
        if self._session_log is not None:
            await self._session_log.close()

    @property
    def all(self):
        return [
            self.call_model, self.ensure_sandbox, self.stop_sandbox, self.run_tool,
            self.request_human, self.mark_expired, self.close_session_log,
        ]

    # ---- private helpers, after the activities that call them ----

    @staticmethod
    def _require_ids(tenant: str, session_id: str) -> None:
        """A tenant or session id the session log would refuse is a data error: retrying cannot help, and the
        activity retries are unbounded, so fail the activity for good."""
        if not tenant:
            raise ApplicationError("the session log needs the tenant", type="MissingTenant", non_retryable=True)
        try:
            check_id("tenant", tenant)
            check_id("session_id", session_id)
        except ValueError as e:
            raise ApplicationError(str(e), type="BadId", non_retryable=True)

    async def _append(self, entry: Entry) -> Entry:
        try:
            return await self._session_log.append(entry)
        except LogStaleAttempt as e:
            # A newer attempt owns this entry: this worker was replaced, and retrying can never help.
            raise ApplicationError(str(e), type="StaleAttempt", non_retryable=True)
        except SessionClosed as e:
            raise ApplicationError(str(e), type="SessionClosed", non_retryable=True)
