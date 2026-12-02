"""Activities: every call to the outside. The workflow decides; these do.

Component: agent-executor (the worker process hosts these next to the workflow).
Activities hold no secrets. The model, sandbox and tool service are injected.
"""
import asyncio
import dataclasses
import logging
from datetime import datetime, timezone

from temporalio import activity
from temporalio.exceptions import ApplicationError

from agent_executor.models import HEARTBEAT_INTERVAL_S, LOG_UNAVAILABLE, AuditCall, HumanRequest, LogEvent, ModelRequest, SessionEnd, ToolCall
from audit.models import LOG_POINT_AUTHORIZE, make_event
from audit.publisher import AuditPublisher, AuditRejected, AuditUnavailable
from fakes.notifier import FakeNotifier
from fakes.sandbox import FakeSandboxController
from fakes.scripted_model import ScriptedModel
from agent_executor.context.config import ContextConfig
from agent_executor.context.tokens import counter_for
from agent_executor.context.stub import READ_RESULT, make_stub, read_stored, stub_old_results
from agent_executor.context.window import ContextTooLarge, fit
from agent_executor.session_log.context import build_context
from agent_executor.session_log.memory import InMemorySessionLog
from agent_executor.session_log.models import (
    PAYLOAD_MODELS, Entry, Kind, ModelReplyPayload, SessionClosed, StaleAttempt as LogStaleAttempt, ToolRequestPayload, ToolResultPayload,
    check_id, seq_for,
)
from agent_executor.session_log.store import SessionLog
from tool_service.service import StaleAttempt, ToolResult, ToolService, UnknownTool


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
        self._session_log = session_log or InMemorySessionLog()
        self.log = self._session_log
        self._context = context or ContextConfig.load()  # how much of a model's window a conversation may use
        self._audit = audit  # None: the executor runs without an audit trail

    @activity.defn
    async def call_model(self, req: ModelRequest) -> dict:
        self._checked(req.tenant, req.session_id)
        # A retry (after a crash) finds the reply the first attempt stored and does not call the model again.
        stored = await self._session_log.get(req.tenant, req.session_id, req.step, Kind.MODEL_REPLY)
        if stored is None:
            # The context is read from the log: everything before this step, and the messages that arrived just before it.
            entries = await self._session_log.read(req.tenant, req.session_id, seq_for(req.step, Kind.INPUT))
            view = self._fit(build_context(entries, req.step), req)
            action = self._model.call(dataclasses.replace(req, history=view))
            stored = await self._append(Entry(
                req.tenant, req.session_id, req.step, Kind.MODEL_REPLY, activity.info().attempt, ModelReplyPayload(action=action)))
        return stored.payload.action

    @activity.defn
    async def record_event(self, ev: LogEvent) -> dict:
        """Writes what the workflow decided to the log (idempotent per place in the session) and returns what is stored, which
        on a retry is what the first attempt wrote."""
        self._checked(ev.tenant, ev.session_id)
        kind = Kind(ev.kind)
        try:
            payload = PAYLOAD_MODELS[kind].model_validate(ev.payload)
        except ValueError as e:  # a payload the log would not accept: retrying cannot help
            raise ApplicationError(f"bad {ev.kind} payload: {e}", type="BadPayload", non_retryable=True)
        stored = await self._append(Entry(ev.tenant, ev.session_id, ev.step, kind, activity.info().attempt, payload))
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
            await asyncio.to_thread(self._audit.publish, event)  # blocking I/O: off the event loop
        except AuditRejected as e:  # the stream will never take this event: not an outage, and a retry cannot help
            raise ApplicationError(str(e), type="BadAuditEvent", non_retryable=True)
        except AuditUnavailable as e:
            raise ApplicationError(str(e), type="AuditUnavailable")  # retryable

    @activity.defn
    async def close_session_log(self, end: SessionEnd) -> None:
        if end.tenant:  # a session that never got as far as a tenant has no log to close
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
            # Retried like any infrastructure failure. If the retries run out and the tool service has never seen this
            # call, the workflow tells the model it was not made (it was not). If an earlier attempt did reach the
            # tool service (it ran, then the worker died), "not made" would be false, so the error carries another
            # type and the workflow gives the honest "outcome unknown" answer.
            seen = await asyncio.to_thread(self._tools.state, key) != "none"
            raise ApplicationError(f"the session log could not be written: {e!r}", type="SessionLogDown" if seen else LOG_UNAVAILABLE) from e
        if call.tool == READ_RESULT:
            # Run here, not by the tool service: it reads an earlier result of this session back from the session log.
            result = await self._read_result(call)
        else:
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
        for part in (self._session_log, self._audit):  # each is closed even if an earlier one fails (an audit producer must flush)
            try:
                if part is not None:
                    closing = part.close()
                    if asyncio.iscoroutine(closing):  # the session log's close is async, the publisher's is not
                        await closing
            except Exception:  # logged, not raised: this runs while the worker shuts down, possibly because of another error
                logging.getLogger("agent_executor").warning("closing %r failed", part, exc_info=True)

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
        args = call.args
        step, offset, limit = args.get("step"), args.get("offset", 0), args.get("limit", self._context.stubbing.fetch_chars)
        if not all(isinstance(n, int) and not isinstance(n, bool) for n in (step, offset, limit)) or min(step, offset, limit) < 0:
            return ToolResult("error", {"error": 'read_result needs {"step": <a step number>} and, to read on, an "offset"'})
        if step >= call.step:
            return ToolResult("error", {"error": f"step {step} has not happened yet"})
        stored = await self._session_log.get(call.tenant, call.session_id, step, Kind.TOOL_RESULT)
        if stored is None or stored.payload.status != "ok":
            return ToolResult("error", {"error": f"step {step} has no result to read"})
        return ToolResult("ok", read_stored(stored.payload.value, step, offset, limit, self._context.stubbing.fetch_chars))

    def _fit(self, messages: list[dict], req: ModelRequest) -> list[dict]:
        """What the model is shown: the conversation, less what does not fit its budget (the log keeps all of it)."""
        budget = self._context.limits_for(req.model).budget()
        counter, cfg = counter_for(req.model), self._context.stubbing
        stubbed = 0
        shrink = None
        if req.can_fetch:  # the agent can read a result back, so a large old one is shown as a stub
            messages, stubbed = stub_old_results(messages, req.step, counter, cfg)
            shrink = lambda m, tokens: make_stub(m, tokens, cfg.preview_chars)  # noqa: E731  (also what a result too big to fit alone becomes)
        try:
            fitted = fit(messages, budget, counter, shrink)
        except ContextTooLarge as e:
            # No retry can make the task and the newest step smaller: fail for good, with the reason.
            raise ApplicationError(str(e), type="ContextTooLarge", non_retryable=True)
        if fitted.omitted or fitted.replaced or stubbed:  # counts only: never the content of a conversation
            activity.logger.info("context fitted to %s tokens for %s: %s messages not shown, %s results replaced, %s stubbed",
                                 budget, req.session_id, fitted.omitted, fitted.replaced, stubbed)
        return fitted.messages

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
            return await self._session_log.append(entry)
        except LogStaleAttempt as e:
            # A newer attempt owns this entry: this worker was replaced, and retrying can never help.
            raise ApplicationError(str(e), type="StaleAttempt", non_retryable=True)
        except SessionClosed as e:
            raise ApplicationError(str(e), type="SessionClosed", non_retryable=True)
