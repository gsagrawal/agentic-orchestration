"""The AgentSession workflow: one generic loop for every agent.

It only decides. Every call to the outside is an activity. No wall-clock time, no
randomness and no I/O in here, so it replays deterministically.
Component: agent-executor.

Step boundary = the top of the loop, between two steps. It is the only place where
queued messages are added to the history and where a stop request is acted on, so a
tool call that is in flight is never interrupted.
"""
import asyncio
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from agent_executor.activities import Activities
    from agent_executor.models import (
        AUDIT_MAX_ATTEMPTS, HEARTBEAT_TIMEOUT_S, LOG_UNAVAILABLE, TOOL_MAX_ATTEMPTS, AuditCall, HumanRequest, ModelRequest, SessionEnd, ToolCall,
    )
    from audit.models import DECISION_ALLOWED, DECISION_DENIED
    from shared.contract import (
        QUERY_COUNTERS, QUERY_HISTORY, QUERY_OPEN_STEP, SIGNAL_MESSAGE, SIGNAL_STOP, UPDATE_REJECT, UPDATE_REPLY,
        WORKFLOW_NAME, Counters, MessageSignal, RejectUpdate, ReplyUpdate, SessionInput, SessionResult, SessionState,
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
SANDBOX_RECREATED = "The sandbox was recreated. Files created in earlier steps are gone."


@workflow.defn(name=WORKFLOW_NAME)
class AgentSession:
    @workflow.init
    def __init__(self, inp: SessionInput) -> None:
        # Runs before any signal handler, so state restored here cannot overwrite what a signal that
        # arrived with the start (or right after a continue-as-new) has already recorded.
        self._inbox: list[dict] = []  # messages not yet shown to the model
        self._seen_message_ids: set[str] = set(inp.carry.seen_message_ids) if inp.carry else set()
        self._replies: dict[int, str] = {}  # step -> the first reply received for it
        self._rejections: dict[int, str] = {}  # step -> the reason, if a human rejected it first
        self._open_step: int | None = None  # the step currently waiting for a human
        self._stop_requested = False
        self._counters = inp.carry.counters if inp.carry else Counters()
        self._history: list[dict] = []  # set by run(); read by the `history` query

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
        self._inbox.append({"role": "user", "message_id": m.message_id, "content": m.text})

    @workflow.signal(name=SIGNAL_STOP)
    def stop(self) -> None:
        self._stop_requested = True

    @workflow.query(name=QUERY_OPEN_STEP)
    def open_step(self) -> int | None:
        return self._open_step

    @workflow.query(name=QUERY_COUNTERS)
    def counters(self) -> Counters:
        return self._counters

    @workflow.query(name=QUERY_HISTORY)
    def history(self) -> list[dict]:
        """The full history. A query is answered by a worker (by replay once the session has ended), and
        the answer must fit in one payload, so this is for debugging and tests, not for a status page."""
        return self._history

    # ---- the loop ----

    @workflow.run
    async def run(self, inp: SessionInput) -> SessionResult:
        agent = inp.agent
        specs = {t.name: t for t in agent.tools}
        carry = inp.carry or SessionState([{"role": "user", "content": inp.message}], 0, [], False, False, 0)
        # The active-run limit, enforced here so that the cleanup in `finally` runs. Temporal's execution
        # timeout (set by the engine, longer than this) is only the hard backstop.
        started_at = carry.started_at or workflow.now()
        deadline = started_at + timedelta(seconds=agent.active_limit_s)
        history = carry.history
        self._history = history
        sandbox_used = carry.sandbox_used
        sandbox_created_before = carry.sandbox_created_before
        step = carry.step
        first_step_of_run = step
        status = "finished"
        continuing = False
        evicted = False
        try:
            while True:
                history.extend(self._inbox)  # step boundary: messages become visible to the model
                self._inbox.clear()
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
                    # Long history: start a fresh run, carrying the history forward. The sandbox is kept.
                    # (is_continue_as_new_suggested is Temporal telling us the run is getting too big;
                    # continue_after_steps is our own earlier threshold, set small in tests.)
                    continuing = True
                    workflow.continue_as_new(SessionInput(
                        inp.session_id, inp.tenant, agent, inp.message,
                        SessionState(history, step, sorted(self._seen_message_ids), sandbox_created_before,
                                     sandbox_used, carry.continued + 1, self._counters, started_at),
                        continue_after_steps=inp.continue_after_steps, user=inp.user,
                    ))
                action = await workflow.execute_activity_method(
                    Activities.call_model,
                    ModelRequest(inp.session_id, step, history, agent.script, agent.loop, inp.tenant),
                    start_to_close_timeout=MODEL_TIMEOUT,
                    retry_policy=RETRY,
                )
                self._counters.model_calls += 1
                history.append({"role": "assistant", "step": step, "action": action})
                if action["do"] == "finish":
                    break
                if action["do"] == "ask_human":
                    outcome = await self._ask_human(
                        inp.session_id, step, action["question"], agent.wait_expiry_s, deadline, history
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
                            history.append({"role": "tool", "step": step, "tool": spec.name, "status": "error",
                                            "value": {"error": AUDIT_UNAVAILABLE if audit == "unavailable" else AUDIT_INVALID}})
                            if audit == "invalid":
                                self._counters.tool_errors += 1
                            step += 1
                            continue
                if not allowed:
                    # Grant check is data-driven and needs no activity: the agent version is input.
                    self._counters.tool_denied += 1
                    history.append({"role": "tool", "step": step, "tool": action["tool"], "status": "denied"})
                else:
                    if spec.type == "code":
                        created = await workflow.execute_activity_method(
                            Activities.ensure_sandbox, inp.session_id,
                            start_to_close_timeout=SHORT_TIMEOUT, retry_policy=RETRY,
                        )
                        if created and sandbox_created_before:
                            # We had one and it is gone: tell the model, so it does not assume its files exist.
                            history.append({"role": "system", "step": step, "content": SANDBOX_RECREATED})
                        sandbox_used = sandbox_created_before = True
                    try:
                        result = await workflow.execute_activity_method(
                            Activities.run_tool,
                            ToolCall(inp.session_id, step, spec.name, action.get("args", {}), inp.tenant),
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
                    self._counters.tool_calls += 1
                    by_tool = self._counters.tool_calls_by_tool
                    by_tool[spec.name] = by_tool.get(spec.name, 0) + 1
                    if result["status"] == "outcome_unknown":
                        self._counters.tool_outcome_unknown += 1
                    if result["status"] == "error":
                        self._counters.tool_errors += 1
                    history.append({"role": "tool", "step": step, "tool": spec.name, **result})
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
        self, session_id: str, step: int, question: str, wait_expiry_s: float, deadline: datetime, history: list[dict]
    ) -> str:
        """Notify once, then wait for the human with no worker held. The wait ends at the waiting timer
        or at the session's deadline, whichever is first.
        Returns "answered", "rejected", "expired", "timed_out" or "stopped"."""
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
            history.append({"role": "human", "step": step, "rejected": True, "content": self._rejections[step]})
            return "rejected"
        if step in self._replies:
            history.append({"role": "human", "step": step, "content": self._replies[step]})
            return "answered"
        return "stopped"
