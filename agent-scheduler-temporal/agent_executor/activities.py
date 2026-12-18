"""Activities: every call to the outside. The workflow decides; these do.

Component: agent-executor (the worker process hosts these next to the workflow).
Activities hold no secrets. The model, sandbox and tool service are injected.
"""
import asyncio
import dataclasses
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from pydantic import ValidationError
from temporalio import activity
from temporalio.exceptions import ApplicationError

from agent_executor.context.builder import ContextBuilder, ViewRequest
from agent_executor.context.config import ContextConfig
from agent_executor.context.stub import READ_RESULT, ReadResultArgs, read_stored
from agent_executor.context.window import ContextTooLarge
from agent_executor.models import HEARTBEAT_INTERVAL_S, LOG_UNAVAILABLE, AuditCall, HumanRequest, LogEvent, ModelRequest, SessionEnd, ToolCall
from agent_executor.session_log.memory import InMemorySessionLog
from agent_executor.session_log.models import (
    PAYLOAD_MODELS, Entry, Kind, ModelReplyPayload, SessionClosed, StaleAttempt as LogStaleAttempt, ToolRequestPayload,
    ToolResultPayload, check_id,
)
from agent_executor.session_log.store import SessionLog
from audit.models import LOG_POINT_AUTHORIZE, make_event
from audit.publisher import AuditPublisher, AuditRejected, AuditUnavailable
from fakes.notifier import FakeNotifier
from fakes.sandbox import FakeSandboxController
from fakes.scripted_model import ScriptedModel
from tool_service.service import StaleAttempt, ToolResult, ToolService, UnknownTool


# The audit publisher's own threads, and how long an activity waits for one publish (less than the activity's start-to-close timeout).
AUDIT_PUBLISH_THREADS = 4
AUDIT_PUBLISH_WAIT_S = 20.0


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
        audit: AuditPublisher | None = None,
        context: ContextConfig | None = None,
    ):
        self._tools = tool_service
        self._sandbox = sandbox
        self._notifier = notifier or FakeNotifier(tool_service.path + ".notifier")
        self._model = model or ScriptedModel()
        # The conversation lives in the log and the model's context is read from it, so there is always one. Without a real
        # one (a test, a laptop) it is in memory: fine for one process, lost on a restart.
        self.log = session_log or InMemorySessionLog()
        self._context = context or ContextConfig.load()  # how much of a model's window a conversation may use
        self._view = ContextBuilder(self._context, self.log, self._model.summarize)
        self._audit = audit  # None: the executor runs without an audit trail
        # Publishing is blocking I/O that can stall (a locked file, a slow disk) and a thread cannot be interrupted, so it gets a small pool
        # of its own: stalled publishes can then never take the threads that tool calls, the sandbox and the session log share.
        self._audit_pool = ThreadPoolExecutor(max_workers=AUDIT_PUBLISH_THREADS, thread_name_prefix="audit-publish")
        self._audit_busy = 0  # publishes started and not yet finished (including ones whose caller gave up waiting)

    @activity.defn
    async def call_model(self, req: ModelRequest) -> dict:
        self._checked(req.tenant, req.session_id)
        # A retry (after a crash) finds the reply the first attempt stored and does not call the model again.
        stored = await self.log.get(req.tenant, req.session_id, req.step, Kind.MODEL_REPLY)
        if stored is None:
            # The context is read from the log: everything before this step, and the messages that arrived just before it.
            try:
                view = await self._view.view(
                    ViewRequest(req.tenant, req.session_id, req.step, req.model, req.can_fetch), activity.info().attempt)
            except ContextTooLarge as e:  # no retry can make the task and the newest step smaller
                raise ApplicationError(str(e), type="ContextTooLarge", non_retryable=True)
            action = self._model.call(dataclasses.replace(req, history=view))
            stored = await self._append(Entry(
                req.tenant, req.session_id, req.step, Kind.MODEL_REPLY, activity.info().attempt, ModelReplyPayload(action=action)))
        return stored.payload.action

    @activity.defn
    async def record_event(self, ev: LogEvent) -> dict:
        """Writes what the workflow decided to the log (idempotent per place in the session) and returns what is stored, which
        on a retry is what the first attempt wrote."""
        self._checked(ev.tenant, ev.session_id)
        kind = ev.kind
        try:
            payload = PAYLOAD_MODELS[kind].model_validate(ev.payload)
        except ValueError as e:  # a payload the log would not accept: retrying cannot help
            raise ApplicationError(f"bad {kind.value} payload: {e}", type="BadPayload", non_retryable=True)
        existing = await self.log.get(ev.tenant, ev.session_id, ev.step, kind)
        if existing is not None:  # this place is written already (a retry, or the activity that ran the tool): first write wins
            return existing.payload.model_dump(mode="json")
        if kind is Kind.TOOL_RESULT and payload.status != "denied":
            # The workflow gave up waiting for run_tool, which could not write its result to the log. Settle the call at the tool
            # service: if it holds the result, that is the truth and goes in the log and to the model, instead of the workflow's
            # guess; if not, the call is fenced, so no attempt still running can store a success after this guess is final.
            held = await asyncio.to_thread(self._tools.settle, f"{ev.session_id}:{ev.step}")
            if held is not None:
                payload = ToolResultPayload(status=held.status, value=held.value, tool=payload.tool)
        try:
            stored = await self._append(Entry(ev.tenant, ev.session_id, ev.step, kind, activity.info().attempt, payload))
        except ApplicationError as e:
            # Lost the race to an attempt of the activity that ran the tool, which wrote this place between the read above and the
            # append: what it wrote is the answer, not a failure.
            existing = await self.log.get(ev.tenant, ev.session_id, ev.step, kind) if e.type == "StaleAttempt" else None
            if existing is None:
                raise
            stored = existing
        return stored.payload.model_dump(mode="json")

    @activity.defn
    async def audit_tool_call(self, call: AuditCall) -> None:
        """[log 1]: the grant decision for one tool call, published before any effect. Returns only once the stream has
        acknowledged the event; raises (and is retried, a bounded number of times) if it cannot. The event id is the same on
        every attempt, so a retry never creates a second record."""
        if self._audit is None:
            return
        try:
            event = make_event(
                event_id=f"{call.session_id}:{call.step}:{LOG_POINT_AUTHORIZE}", ts=call.ts,
                tenant=call.tenant, user=call.user, agent_id=call.agent_id, agent_version=call.agent_version,
                session_id=call.session_id, step=call.step, log_point=LOG_POINT_AUTHORIZE, tool=call.tool,
                decision=call.decision, reason=call.reason, args=call.args)
        except (ValueError, TypeError, RecursionError) as e:  # a malformed id or decision, or arguments that cannot be made into JSON
            raise ApplicationError(f"{type(e).__name__}: {e}", type="BadAuditEvent", non_retryable=True)  # retrying cannot help
        try:
            await self._publish(event)
        except AuditRejected as e:  # the stream will never take this event: not an outage, and a retry cannot help
            raise ApplicationError(str(e), type="BadAuditEvent", non_retryable=True)
        except AuditUnavailable as e:
            raise ApplicationError(str(e), type="AuditUnavailable")  # retryable

    @activity.defn
    async def close_session_log(self, end: SessionEnd) -> None:
        if end.tenant:  # a session that never got as far as a tenant has no log to close
            self._require_ids(end.tenant, end.session_id)
            await self.log.close_session(end.tenant, end.session_id, datetime.now(timezone.utc))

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
        self._checked(call.tenant, call.session_id)
        # Before the effect: the record that the call was attempted. It is not what stops a double execution (the
        # idempotency key at the tool service is, as before); a request with no result after a crash is the log's
        # evidence that the effect may have happened.
        try:
            await self._append(Entry(
                call.tenant, call.session_id, call.step, Kind.TOOL_REQUEST, attempt,
                ToolRequestPayload(tool=call.tool, args=call.args, key=key, sandbox_recreated=call.sandbox_recreated)))
        except ApplicationError:
            raise  # stale attempt or ended session
        except Exception as e:
            # Retried like any infrastructure failure. If the retries run out the workflow reads the error type. "Not made" is
            # only true if no attempt can still run the effect: an earlier attempt may be a thread that is on its way to the
            # tool service and cannot be interrupted. So the tool service checks that it has never seen this call and raises
            # the fence in the same transaction; an old attempt that arrives later is then rejected as stale. If an attempt
            # did reach it, the honest answer is "outcome unknown".
            not_made = await asyncio.to_thread(self._tools.fence_if_unseen, key, attempt)
            raise ApplicationError(f"the session log could not be written: {e!r}", type=LOG_UNAVAILABLE if not_made else "SessionLogDown") from e
        # The tool service is blocking (SQLite, sleep): keep it off the event loop. Both branches heartbeat from the loop while
        # they run so Temporal can tell this worker is alive.
        if call.tool == READ_RESULT:  # run here, not by the tool service: it reads an earlier result of this session from the log
            running = asyncio.ensure_future(self._read_result(call))
        else:
            running = asyncio.ensure_future(asyncio.to_thread(self._tools.execute, key, attempt, call.tool, call.args))
        try:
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
            if call.tool == READ_RESULT:
                running.cancel()  # a read only: nothing to finish
            else:
                running.add_done_callback(_consume)  # the thread cannot be interrupted; let it finish quietly
            raise
        outcome = {"status": result.status, "value": result.value}
        try:
            # The model's next context is read from this entry, so it has to be there: the log keeps the scrubbed copy, and the
            # scrubbed copy is what the model is shown. If the write fails the activity fails and is retried; the tool service
            # holds the result under its key, so the retry runs nothing again and only writes the entry.
            await self._append(Entry(
                call.tenant, call.session_id, call.step, Kind.TOOL_RESULT, attempt,
                ToolResultPayload(status=result.status, value=result.value, tool=call.tool)))
        except ApplicationError:
            raise  # stale attempt or ended session: this worker must stop
        except Exception as e:
            raise ApplicationError(f"the session log could not be written after the tool ran: {e!r}", type="SessionLogDown") from e
        return outcome

    @activity.defn
    async def request_human(self, req: HumanRequest) -> bool:
        """Sends the notification once per (session, step); a retry finds the key and sends nothing."""
        return await asyncio.to_thread(self._notifier.notify, f"{req.session_id}:{req.step}", req.question)

    @activity.defn
    async def mark_expired(self, session_id: str) -> None:
        await asyncio.to_thread(self._notifier.expire, session_id)

    async def close(self) -> None:
        """Releases the session log's connections and the audit publisher (called when the worker shuts down)."""
        for part in (self.log, self._audit):  # each is closed even if an earlier one fails (an audit producer must flush)
            try:
                if part is not None:
                    closing = part.close()
                    if asyncio.iscoroutine(closing):  # the session log's close is async, the publisher's is not
                        await closing
            except Exception:  # logged, not raised: this runs while the worker shuts down, possibly because of another error
                logging.getLogger("agent_executor").warning("closing %r failed", part, exc_info=True)
        self._audit_pool.shutdown(wait=False, cancel_futures=True)  # a stalled publish thread must not hold up shutdown

    @property
    def all(self):
        return [
            self.call_model, self.ensure_sandbox, self.stop_sandbox, self.run_tool,
            self.request_human, self.mark_expired, self.close_session_log, self.audit_tool_call, self.record_event,
        ]

    # ---- private helpers, after the activities that call them ----

    async def _read_result(self, call: ToolCall) -> ToolResult:
        """read_result {"step": n, "offset": 0}: a part of what the tool of step n returned, as the log holds it (the scrubbed copy).
        It only reads, so a retry is safe, and it reads only this session's own log, whatever the arguments say."""
        try:
            args = ReadResultArgs.model_validate(call.args)
        except ValidationError:
            return ToolResult("error", {"error": 'read_result needs {"step": <a step number>} and, to read on, an "offset"'})
        if args.step >= call.step:
            return ToolResult("error", {"error": f"step {args.step} has not happened yet"})
        stored = await self.log.get(call.tenant, call.session_id, args.step, Kind.TOOL_RESULT)
        if stored is None or stored.payload.status != "ok":
            return ToolResult("error", {"error": f"step {args.step} has no result to read"})
        return ToolResult("ok", read_stored(stored.payload.value, args.step, args.offset, args.limit, self._context.stubbing.fetch_chars))

    async def _publish(self, event) -> None:
        """Publishes on the audit pool, waiting at most AUDIT_PUBLISH_WAIT_S. The event id is the same on every attempt, so if a publish
        that was given up on still lands later, the retry's duplicate is dropped by the writer."""
        if self._audit_busy >= AUDIT_PUBLISH_THREADS:  # every audit thread is stuck: say so at once rather than queue behind them
            raise AuditUnavailable("all the audit publisher's threads are busy (a publish is stalled)")
        loop = asyncio.get_running_loop()
        self._audit_busy += 1
        future = loop.run_in_executor(self._audit_pool, self._audit.publish, event)
        future.add_done_callback(lambda _f: setattr(self, "_audit_busy", self._audit_busy - 1))
        try:
            await asyncio.wait_for(asyncio.shield(future), AUDIT_PUBLISH_WAIT_S)
        except asyncio.TimeoutError:
            future.add_done_callback(_consume)  # the thread cannot be interrupted; let it finish quietly
            raise AuditUnavailable(f"the audit publish did not finish within {AUDIT_PUBLISH_WAIT_S:.0f}s") from None

    def _checked(self, tenant: str, session_id: str) -> None:
        """The context is read from the log by tenant and session, so a call without a valid tenant cannot be served, and no retry
        can fix that: the activity fails for good (the activity retries are unbounded)."""
        if not tenant:
            raise ApplicationError("this call carries no tenant, so there is no session log to read its context from", type="BadId", non_retryable=True)
        self._require_ids(tenant, session_id)

    @staticmethod
    def _require_ids(tenant: str, session_id: str) -> None:
        """A tenant or session id the session log would refuse is a data error: retrying cannot help, and the
        activity retries are unbounded, so fail the activity for good."""
        try:
            check_id("tenant", tenant)
            check_id("session_id", session_id)
        except ValueError as e:
            raise ApplicationError(str(e), type="BadId", non_retryable=True)

    async def _append(self, entry: Entry) -> Entry:
        try:
            return await self.log.append(entry)
        except LogStaleAttempt as e:
            # A newer attempt owns this entry: this worker was replaced, and retrying can never help.
            raise ApplicationError(str(e), type="StaleAttempt", non_retryable=True)
        except SessionClosed as e:
            raise ApplicationError(str(e), type="SessionClosed", non_retryable=True)
