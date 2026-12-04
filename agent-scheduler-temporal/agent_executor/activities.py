"""Activities: every call to the outside. The workflow decides; these do.

Component: agent-executor (the worker process hosts these next to the workflow).
Activities hold no secrets. The model, sandbox and tool service are injected.
"""
import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from temporalio import activity
from temporalio.exceptions import ApplicationError

from agent_executor.models import HEARTBEAT_INTERVAL_S, LOG_UNAVAILABLE, AuditCall, HumanRequest, ModelRequest, SessionEnd, ToolCall
from audit.models import LOG_POINT_AUTHORIZE, make_event
from audit.publisher import AuditPublisher, AuditRejected, AuditUnavailable
from fakes.notifier import FakeNotifier
from fakes.sandbox import FakeSandboxController
from fakes.scripted_model import ScriptedModel
from agent_executor.session_log.models import (
    Entry, Kind, ModelReplyPayload, SessionClosed, StaleAttempt as LogStaleAttempt, ToolRequestPayload, ToolResultPayload, check_id,
)
from agent_executor.session_log.store import SessionLog
from tool_service.service import StaleAttempt, ToolService, UnknownTool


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
    ):
        self._tools = tool_service
        self._sandbox = sandbox
        self._notifier = notifier or FakeNotifier(tool_service.path + ".notifier")
        self._model = model or ScriptedModel()
        self._session_log = session_log  # None: the executor runs without a session log
        self._audit = audit  # None: the executor runs without an audit trail
        # Publishing is blocking I/O that can stall (a locked file, a slow disk) and a thread cannot be interrupted, so it gets a small pool
        # of its own: stalled publishes can then never take the threads that tool calls, the sandbox and the session log share.
        self._audit_pool = ThreadPoolExecutor(max_workers=AUDIT_PUBLISH_THREADS, thread_name_prefix="audit-publish")
        self._audit_busy = 0  # publishes started and not yet finished (including ones whose caller gave up waiting)

    @activity.defn
    async def call_model(self, req: ModelRequest) -> dict:
        if not self._logging(req.tenant, req.session_id):
            return self._model.call(req)
        # A retry (after a crash) finds the reply the first attempt stored and does not call the model again.
        stored = await self._session_log.get(req.tenant, req.session_id, req.step, Kind.MODEL_REPLY)
        if stored is None:
            action = self._model.call(req)
            stored = await self._append(Entry(
                req.tenant, req.session_id, req.step, Kind.MODEL_REPLY, activity.info().attempt, ModelReplyPayload(action=action)))
        return stored.payload.action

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
        if self._logging(end.tenant, end.session_id):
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
        log_on = self._logging(call.tenant, call.session_id)
        if log_on:
            # Before the effect: the record that the call was attempted. It is not what stops a double execution (the
            # idempotency key at the tool service is, as before); a request with no result after a crash is the log's
            # evidence that the effect may have happened.
            try:
                await self._append(Entry(
                    call.tenant, call.session_id, call.step, Kind.TOOL_REQUEST, attempt,
                    ToolRequestPayload(tool=call.tool, args=call.args, key=key)))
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
        if log_on:
            try:
                # The log keeps a scrubbed copy; the workflow gets the real result, so turning the log on changes nothing
                # for the agent.
                await self._append(Entry(
                    call.tenant, call.session_id, call.step, Kind.TOOL_RESULT, attempt, ToolResultPayload(status=result.status, value=result.value)))
            except ApplicationError:
                raise  # stale attempt or ended session: this worker must stop
            except Exception:
                # The effect has happened. Failing the activity now would retry it, burn the retry budget and could tell
                # the model a call that succeeded did not. A lost log entry is the lesser harm; the result is still in
                # the workflow history.
                activity.logger.warning("session log write failed after the tool ran; carrying on", exc_info=True)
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
        for part in (self._session_log, self._audit):  # each is closed even if an earlier one fails (an audit producer must flush)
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
            self.request_human, self.mark_expired, self.close_session_log, self.audit_tool_call,
        ]

    # ---- private helpers, after the activities that call them ----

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

    def _logging(self, tenant: str, session_id: str) -> bool:
        """True if this call is logged. An activity scheduled before the session log was switched on carries no tenant;
        it is not logged (and a warning says so) rather than failing a session that is already running. A tenant or
        session id the log would refuse is a data error: retrying cannot help, and the activity retries are unbounded,
        so the activity fails for good."""
        if self._session_log is None:
            return False
        if not tenant:
            activity.logger.warning("no tenant on this call (scheduled before the session log was on?): not logged")
            return False
        self._require_ids(tenant, session_id)
        return True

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
            return await self._session_log.append(entry)
        except LogStaleAttempt as e:
            # A newer attempt owns this entry: this worker was replaced, and retrying can never help.
            raise ApplicationError(str(e), type="StaleAttempt", non_retryable=True)
        except SessionClosed as e:
            raise ApplicationError(str(e), type="SessionClosed", non_retryable=True)
