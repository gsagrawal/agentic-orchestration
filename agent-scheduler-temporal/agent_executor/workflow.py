"""The AgentSession workflow: one generic loop for every agent.

It only decides. Every call to the outside is an activity. No wall-clock time, no
randomness and no I/O in here, so it replays deterministically.
Component: agent-executor.

Step boundary = the top of the loop, between two steps. It is the only place where
queued messages are written to the session log and where a stop request is acted on, so a
tool call that is in flight is never interrupted.

The workflow holds progress only (the step, the counters, the messages not yet logged). The conversation is in
the session log: the model activity reads its context from there, and every outcome the workflow itself decides
(a denied call, a human's answer) is written to it through `record_event`. So what Temporal stores and carries
across a continue-as-new does not grow with the size of the conversation.
"""
import asyncio
from dataclasses import asdict
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from agent_executor.activities import Activities
    from agent_executor.context.stub import READ_RESULT
    from agent_executor.models import (
        AUDIT_MAX_ATTEMPTS, HEARTBEAT_TIMEOUT_S, LOG_UNAVAILABLE, TOOL_MAX_ATTEMPTS, AuditCall, HumanRequest, LogEvent, ModelRequest, SessionEnd, ToolCall,
    )
    from audit.models import DECISION_ALLOWED, DECISION_DENIED
    from agent_executor.session_log.models import HumanReplyPayload, InputPayload, Kind, Payload, ToolResultPayload
    from shared.contract import (
        QUERY_COUNTERS, QUERY_OPEN_STEP, SIGNAL_MESSAGE, SIGNAL_STOP, UPDATE_REJECT, UPDATE_REPLY,
        WORKFLOW_NAME, Counters, InboxMessage, MessageSignal, RejectUpdate, ReplyUpdate, SessionInput, SessionResult, SessionState,
    )

# Retries are unbounded by design (tool calls are at-least-once); only the backoff is capped.
RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=10))
# A tool call retries infrastructure errors only, a bounded number of times (see models.TOOL_MAX_ATTEMPTS).
# A tool error (bad arguments, the tool itself) is not an exception here: the activity returns it as a result.
TOOL_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=10), maximum_attempts=TOOL_MAX_ATTEMPTS)
# Closing the session log is bookkeeping: a few tries, then give up rather than hold a finished session open.
CLOSE_LOG_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=10), maximum_attempts=5)
# The audit entry before a tool call: bounded, because past the limit the call is refused ("audit unavailable"), not held forever.
AUDIT_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_interval=timedelta(seconds=10),
                          maximum_attempts=AUDIT_MAX_ATTEMPTS, non_retryable_error_types=["BadAuditEvent"])
# How long the audit activity may wait for a worker to start it. The retry limit and the start-to-close timeout bound only the attempts that
# start; with no worker taking the task (none running, or none that has the activity), this is what makes the call end as "audit unavailable".
AUDIT_SCHEDULE_TO_START = timedelta(seconds=60)
AUDIT_UNAVAILABLE = "audit unavailable: the call was not made"
AUDIT_INVALID = "no valid audit entry can be made for this call: the call was not made"
MODEL_TIMEOUT = timedelta(seconds=60)
SHORT_TIMEOUT = timedelta(seconds=30)


@workflow.defn(name=WORKFLOW_NAME)
class AgentSession:
    @workflow.init
    def __init__(self, inp: SessionInput) -> None:
        # Runs before any signal handler, so state restored here cannot overwrite what a signal that
        # arrived with the start (or right after a continue-as-new) has already recorded.
        # Messages not yet in the session log (so not yet shown to the model). The first message of a session is the first of them.
        self._inbox: list[InboxMessage] = list(inp.carry.pending) if inp.carry else [InboxMessage(inp.message)]
        self._seen_message_ids: set[str] = set(inp.carry.seen_message_ids) if inp.carry else set()
        self._replies: dict[int, str] = {}  # step -> the first reply received for it
        self._rejections: dict[int, str] = {}  # step -> the reason, if a human rejected it first
        self._open_step: int | None = None  # the step currently waiting for a human
        self._stop_requested = False
        self._deadline: datetime | None = None  # the active-run limit, set when the loop starts; a log write gives up at it
        self._counters = inp.carry.counters if inp.carry else Counters()

    # ---- reply and reject are updates, so the caller learns at once whether they were taken ----
    # The validator runs before the update is accepted and writes nothing to the history; if it
    # raises, the caller gets the error straight away. The first of reply and reject for a step wins.

    def _check_answerable(self, step: int) -> None:
        if step != self._open_step:
            raise ApplicationError(f"step {step} is not the step waiting for a human", type="NotOpenStep", non_retryable=True)
        if step in self._replies or step in self._rejections:
            raise ApplicationError(f"step {step} was already answered", type="NotOpenStep", non_retryable=True)

    @workflow.update(name=UPDATE_REPLY)
    async def reply(self, r: ReplyUpdate) -> None:
        self._replies[r.step] = r.text

    @reply.validator
    def validate_reply(self, r: ReplyUpdate) -> None:
        self._check_answerable(r.step)

    @workflow.update(name=UPDATE_REJECT)
    async def reject(self, r: RejectUpdate) -> None:
        self._rejections[r.step] = r.reason

    @reject.validator
    def validate_reject(self, r: RejectUpdate) -> None:
        self._check_answerable(r.step)

    # ---- message and stop stay signals: fire and forget, acted on at the step boundary ----

    @workflow.signal(name=SIGNAL_MESSAGE)
    def message(self, m: MessageSignal) -> None:
        if m.message_id in self._seen_message_ids:
            return
        self._seen_message_ids.add(m.message_id)
        self._inbox.append(InboxMessage(m.text, m.message_id))

    @workflow.signal(name=SIGNAL_STOP)
    def stop(self) -> None:
        self._stop_requested = True

    @workflow.query(name=QUERY_OPEN_STEP)
    def open_step(self) -> int | None:
        return self._open_step

    @workflow.query(name=QUERY_COUNTERS)
    def counters(self) -> Counters:
        return self._counters

    # ---- the loop ----

    @workflow.run
    async def run(self, inp: SessionInput) -> SessionResult:
        agent = inp.agent
        specs = {t.name: t for t in agent.tools}
        carry = inp.carry or SessionState(0, [], False, False, 0)
        # The active-run limit, enforced here so that the cleanup in `finally` runs. Temporal's execution
        # timeout (set by the engine, longer than this) is only the hard backstop.
        started_at = carry.started_at or workflow.now()
        deadline = self._deadline = started_at + timedelta(seconds=agent.active_limit_s)
        sandbox_used = carry.sandbox_used
        sandbox_created_before = carry.sandbox_created_before
        step = carry.step
        first_step_of_run = step
        status = "finished"
        continuing = False
        evicted = False
        try:
            while True:
                if self._stop_requested:
                    status = "stopped"
                    break
                if workflow.now() >= deadline:  # checked at the boundary: a tool call in flight is not cut off
                    status = "timed_out"
                    break
                if step >= agent.step_cap:
                    status = "step_cap"
                    break
                too_many_steps = inp.continue_after_steps and step - first_step_of_run >= inp.continue_after_steps
                if too_many_steps or workflow.info().is_continue_as_new_suggested():
                    # Long run: start a fresh one. Only progress is carried (the conversation is in the session log, whatever
                    # its size), and the sandbox is kept. (is_continue_as_new_suggested is Temporal telling us the run's
                    # event history is getting too big; continue_after_steps is our own earlier threshold, set small in tests.)
                    continuing = True
                    workflow.continue_as_new(SessionInput(
                        inp.session_id, inp.tenant, agent, inp.message,
                        SessionState(step, sorted(self._seen_message_ids), sandbox_created_before,
                                     sandbox_used, carry.continued + 1, list(self._inbox), self._counters, started_at),
                        continue_after_steps=inp.continue_after_steps, user=inp.user,
                    ))
                if self._inbox:
                    # Step boundary: the messages that arrived are written to the log, and so become part of what the model
                    # is shown. Only those already queued are taken: one that arrives while the write is retried waits for the next step.
                    batch = list(self._inbox)
                    written = await self._record(inp, step, Kind.INPUT, InputPayload(
                        messages=[{k: v for k, v in asdict(m).items() if v is not None} for m in batch]))
                    if written is None:  # a stop or the deadline came while the log was down: the checks above end the session
                        continue
                    del self._inbox[:len(batch)]
                # The model activity reads its context from the session log, so with the log down it is retried without limit:
                # a stop or the active-run limit gives the wait up (the checks at the top of the loop then end the session).
                action = await self._until_stop_or_deadline(workflow.execute_activity_method(
                    Activities.call_model,
                    ModelRequest(inp.session_id, step, [], agent.script, agent.loop, inp.tenant, agent.model,
                                 can_fetch=READ_RESULT in specs and specs[READ_RESULT].grant in agent.grants),
                    start_to_close_timeout=MODEL_TIMEOUT,
                    retry_policy=RETRY,
                ))
                if action is None:
                    continue
                self._counters.model_calls += 1
                if action["do"] == "finish":
                    break
                if action["do"] == "ask_human":
                    outcome = await self._ask_human(
                        inp, step, action["question"], agent.wait_expiry_s, deadline
                    )
                    if outcome == "answered":
                        step += 1
                        continue
                    if outcome == "rejected":
                        status = "rejected"
                        break
                    if outcome in ("expired", "timed_out"):
                        status = outcome
                        break
                    continue  # stopped while waiting: the boundary above ends the session
                if action["do"] != "tool":
                    # A plain exception would make Temporal retry the task forever; this fails the session.
                    raise ApplicationError(f"unsupported action {action['do']!r}", non_retryable=True)

                spec = specs.get(action["tool"])
                allowed = spec is not None and spec.grant in agent.grants
                if workflow.patched("audit-tool-calls"):
                    # [log 1]: the decision is recorded before anything happens. If the record cannot be made durable,
                    # an allowed call is not made (fail closed); a denied one is denied either way.
                    audit = await self._audit_call(
                        inp, step, action["tool"], action.get("args", {}), DECISION_ALLOWED if allowed else DECISION_DENIED,
                        "" if allowed else ("unknown tool" if spec is None else f"grant {spec.grant!r} not held"))
                    if audit != "ok":
                        if audit == "unavailable":
                            self._counters.audit_unavailable += 1  # the stream's fault; not counted when the entry itself is invalid
                        if allowed:
                            await self._record(inp, step, Kind.TOOL_RESULT, ToolResultPayload(tool=spec.name, status="error", value={
                                "error": AUDIT_UNAVAILABLE if audit == "unavailable" else AUDIT_INVALID}))
                            if audit == "invalid":
                                self._counters.tool_errors += 1
                            step += 1
                            continue
                if not allowed:
                    # Grant check is data-driven and needs no activity: the agent version is input.
                    self._counters.tool_denied += 1
                    await self._record(inp, step, Kind.TOOL_RESULT, ToolResultPayload(tool=action["tool"], status="denied"))
                else:
                    recreated = False
                    if spec.type == "code":
                        created = await workflow.execute_activity_method(
                            Activities.ensure_sandbox, inp.session_id,
                            start_to_close_timeout=SHORT_TIMEOUT, retry_policy=RETRY,
                        )
                        # If we had one and it is gone, the model is told (the request entry says so), so it does not assume its files exist.
                        recreated = bool(created and sandbox_created_before)
                        sandbox_used = sandbox_created_before = True
                    try:
                        result = await workflow.execute_activity_method(
                            Activities.run_tool,
                            ToolCall(inp.session_id, step, spec.name, action.get("args", {}), inp.tenant, recreated),
                            start_to_close_timeout=timedelta(seconds=spec.timeout_s),
                            heartbeat_timeout=timedelta(seconds=HEARTBEAT_TIMEOUT_S),
                            retry_policy=TOOL_RETRY,
                        )
                    except ActivityError as e:
                        if isinstance(e.cause, ApplicationError) and e.cause.non_retryable:
                            raise  # a data error such as an unknown tool: the session fails, as before
                        if isinstance(e.cause, ApplicationError) and e.cause.type == LOG_UNAVAILABLE:
                            # The session log was down before the tool ran: the call was not made.
                            result = {"status": "error", "value": {"error": "session log unavailable: the call was not made"}}
                        else:
                            result = self._gave_up(spec)  # the retries ran out
                        # The activity could not write it. What is stored wins: it is the tool service's own result if it holds one,
                        # and what the model is shown and the counters below must agree with it.
                        stored = await self._record(inp, step, Kind.TOOL_RESULT, ToolResultPayload(tool=spec.name, **result))
                        if stored is not None:  # (None: a stop or the deadline came while the log was down; the session is ending)
                            result = {"status": stored["status"], "value": stored["value"]}
                    self._counters.tool_calls += 1
                    by_tool = self._counters.tool_calls_by_tool
                    by_tool[spec.name] = by_tool.get(spec.name, 0) + 1
                    if result["status"] == "outcome_unknown":
                        self._counters.tool_outcome_unknown += 1
                    if result["status"] == "error":
                        self._counters.tool_errors += 1
                step += 1
        except GeneratorExit:
            # The workflow object is being garbage collected, so nothing can be awaited. (When the SDK evicts a workflow it
            # ignores any command issued meanwhile, so the cleanup below is harmless there.)
            evicted = True
            raise
        finally:
            try:
                if sandbox_used and not continuing and not evicted:
                    await workflow.execute_activity_method(
                        Activities.stop_sandbox, inp.session_id,
                        start_to_close_timeout=SHORT_TIMEOUT, retry_policy=RETRY,
                    )
            finally:  # whatever happened to the sandbox, the log's retention clock must still start
                if not continuing and not evicted and workflow.patched("close-session-log"):
                    # A no-op when no session log is configured. `patched`: a session started before this existed
                    # replays without the extra activity.
                    try:
                        await workflow.execute_activity_method(
                            Activities.close_session_log, SessionEnd(inp.session_id, inp.tenant),
                            start_to_close_timeout=SHORT_TIMEOUT, retry_policy=CLOSE_LOG_RETRY,
                        )
                    except ActivityError:
                        pass  # a log outage must not hold the session open; the purge job sweeps sessions that never closed
        return SessionResult(status=status, steps=step, continued=carry.continued, counters=self._counters)

    async def _record(self, inp: SessionInput, step: int, kind: Kind, payload: Payload) -> dict | None:
        """Writes what the workflow decided to the session log. Retried without limit while the log is down, because the model could
        not be shown what happened (the log is where its context comes from), but only until a stop is requested or the active-run
        limit is reached: then the write is given up (None) so that the session can end and clean up its sandbox. Otherwise returns
        what is stored for that place, which is not always what was asked for: the first write wins."""
        return await self._until_stop_or_deadline(workflow.execute_activity_method(
            Activities.record_event, LogEvent(inp.session_id, inp.tenant, step, kind, payload.model_dump(mode="json")),
            start_to_close_timeout=SHORT_TIMEOUT, retry_policy=RETRY,
        ))

    async def _until_stop_or_deadline(self, call):
        """Awaits an activity that is retried without limit, but only until a stop is requested or the active-run limit is reached:
        then it is cancelled and None is returned, so the session can end and clean up its sandbox even while what the activity
        waits for (the session log) is down. Otherwise returns the activity's result (or raises its failure)."""
        task = asyncio.ensure_future(call)
        remaining_s = max(0.0, (self._deadline - workflow.now()).total_seconds())
        try:
            await workflow.wait_condition(lambda: task.done() or self._stop_requested, timeout=timedelta(seconds=remaining_s))
        except asyncio.TimeoutError:
            pass
        except BaseException:  # the workflow itself is being cancelled: the activity is ours, so it is cancelled with it
            task.cancel()
            raise
        if task.done():
            return task.result()
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, ActivityError):
            pass
        return None

    async def _audit_call(self, inp: SessionInput, step: int, tool: str, args: dict, decision: str, reason: str) -> str:
        """"ok" once the audit entry for this call is durable; "unavailable" if the stream could not take it after the bounded
        retries; "invalid" if no valid entry can be made for the call (for example a session with no tenant), which no retry fixes."""
        try:
            await workflow.execute_activity_method(
                Activities.audit_tool_call,
                AuditCall(inp.session_id, inp.tenant, inp.user, inp.agent.agent_id, inp.agent.version, step, str(tool), args,
                          decision, workflow.now().isoformat(), reason),
                start_to_close_timeout=SHORT_TIMEOUT, schedule_to_start_timeout=AUDIT_SCHEDULE_TO_START, retry_policy=AUDIT_RETRY,
            )
            return "ok"
        except ActivityError as e:
            return "invalid" if isinstance(e.cause, ApplicationError) and e.cause.type == "BadAuditEvent" else "unavailable"

    @staticmethod
    def _gave_up(spec) -> dict:
        """The tool infrastructure kept failing until the retries ran out, so the workflow cannot tell
        whether any attempt got through. An idempotent tool is safe to try again later, so the model is
        told "error". For one that is not, the honest and safe answer is "outcome unknown"."""
        if spec.idempotent:
            return {"status": "error", "value": {"error": f"{spec.name} was not run: the tool infrastructure failed after {TOOL_MAX_ATTEMPTS} attempts"}}
        return {"status": "outcome_unknown", "value": None}

    async def _ask_human(
        self, inp: SessionInput, step: int, question: str, wait_expiry_s: float, deadline: datetime
    ) -> str:
        """Notify once, then wait for the human with no worker held. The wait ends at the waiting timer
        or at the session's deadline, whichever is first.
        Returns "answered", "rejected", "expired", "timed_out" or "stopped"."""
        session_id = inp.session_id
        self._open_step = step
        await workflow.execute_activity_method(
            Activities.request_human, HumanRequest(session_id, step, question),
            start_to_close_timeout=SHORT_TIMEOUT, retry_policy=RETRY,
        )
        remaining_s = (deadline - workflow.now()).total_seconds()
        limit_comes_first = remaining_s <= wait_expiry_s  # on a tie the limit wins
        try:
            await workflow.wait_condition(
                lambda: step in self._replies or step in self._rejections or self._stop_requested,
                timeout=timedelta(seconds=max(0.0, min(wait_expiry_s, remaining_s))),
            )
        except asyncio.TimeoutError:
            if limit_comes_first:  # the session ran out of time while waiting; the wait did not expire
                self._open_step = None
                return "timed_out"
            await workflow.execute_activity_method(
                Activities.mark_expired, session_id,
                start_to_close_timeout=SHORT_TIMEOUT, retry_policy=RETRY,
            )
            self._open_step = None
            return "expired"
        self._open_step = None
        if step in self._rejections:
            await self._record(inp, step, Kind.HUMAN_REPLY, HumanReplyPayload(content=self._rejections[step], rejected=True))
            return "rejected"
        if step in self._replies:
            await self._record(inp, step, Kind.HUMAN_REPLY, HumanReplyPayload(content=self._replies[step]))
            return "answered"
        return "stopped"
