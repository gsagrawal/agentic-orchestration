"""TemporalClient: the session manager's way to reach the agent executor, through Temporal.

It implements SessionEngine (session_manager/service/engine.py) and is the only place in the session
manager that touches Temporal. Session id = workflow id. It is a Temporal *client*: it starts workflows,
sends them updates and signals, and queries and describes them. It never runs workflow code and does not
import the executor: it knows the executor only through the names and data in shared/contract.py.
"""
import asyncio
import dataclasses
from datetime import timedelta

from temporalio.api.enums.v1 import IndexedValueType
from temporalio.api.operatorservice.v1 import AddSearchAttributesRequest
from temporalio.client import (
    Client, WorkflowExecutionStatus, WorkflowUpdateFailedError, WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.common import SearchAttributeKey, SearchAttributePair, TypedSearchAttributes, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from session_manager.service.engine import (
    EngineUnavailable, NotOpenStep, SessionEnded, SessionStatus, SessionSummary, StartOutcomeUnknown,
    check_identifier,
)
from shared.agent import AgentVersion
from shared.contract import (
    QUERY_COUNTERS, SIGNAL_MESSAGE, SIGNAL_STOP, TASK_QUEUE, UPDATE_REJECT, UPDATE_REPLY, WORKFLOW_NAME,
    Counters, MessageSignal, RejectUpdate, ReplyUpdate, SessionInput, SessionResult,
)


# Who a session belongs to, kept as search attributes on its workflow so that no other store is needed:
# TenantId is what the quota counts, StartedBy is who may reply, reject, message and stop.
TENANT_ID = SearchAttributeKey.for_keyword("TenantId")
STARTED_BY = SearchAttributeKey.for_keyword("StartedBy")


async def register_search_attributes(client: Client) -> None:
    """Make TenantId and StartedBy known to the server. Idempotent. On a real cluster an operator
    does this once; the dev server needs it every time it starts."""
    try:
        await client.operator_service.add_search_attributes(
            AddSearchAttributesRequest(
                namespace=client.namespace,
                search_attributes={
                    TENANT_ID.name: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
                    STARTED_BY.name: IndexedValueType.INDEXED_VALUE_TYPE_KEYWORD,
                },
            )
        )
    except RPCError as e:
        if e.status != RPCStatusCode.ALREADY_EXISTS:
            raise


# How a workflow that returned normally ended: SessionResult.status (see models.py).
RESULT_STATUS = {
    "finished": SessionStatus.FINISHED,
    "step_cap": SessionStatus.STEP_CAP,
    "stopped": SessionStatus.STOPPED,
    "expired": SessionStatus.EXPIRED,
    "rejected": SessionStatus.REJECTED,
    "timed_out": SessionStatus.TIMED_OUT,  # the workflow ended itself at its active-run limit
}
# Temporal's own end states for a workflow that did not return (TIMED_OUT here is the hard backstop). TERMINATED (an operator killed it) is
# reported as failed; CONTINUED_AS_NEW cannot be seen by id (that is the latest run) but is still running.
TEMPORAL_STATUS = {
    WorkflowExecutionStatus.RUNNING: SessionStatus.RUNNING,
    WorkflowExecutionStatus.CONTINUED_AS_NEW: SessionStatus.RUNNING,
    WorkflowExecutionStatus.FAILED: SessionStatus.FAILED,
    WorkflowExecutionStatus.TIMED_OUT: SessionStatus.TIMED_OUT,
    WorkflowExecutionStatus.CANCELED: SessionStatus.STOPPED,
    WorkflowExecutionStatus.TERMINATED: SessionStatus.FAILED,
}


# The active-run limit is enforced by the workflow itself (so it can clean up). Temporal's execution
# timeout is only a hard backstop for a workflow that cannot enforce it (no worker running, or stuck),
# so it is this much longer than the limit. ASSUMPTION: one hour, not tuned.
BACKSTOP_MARGIN_S = 3600.0

# RPC errors after which a request may or may not have been applied by the server.
AMBIGUOUS_STATUSES = {
    RPCStatusCode.DEADLINE_EXCEEDED, RPCStatusCode.UNAVAILABLE, RPCStatusCode.CANCELLED,
    RPCStatusCode.UNKNOWN, RPCStatusCode.INTERNAL, RPCStatusCode.ABORTED,
}

# Visibility (the store that count_workflows reads) is updated a moment after a workflow starts or ends.
# start() waits up to this long for the new session to show up, so the next quota check sees it.
VISIBILITY_WAIT_S = 5.0
VISIBILITY_POLL_S = 0.02


class TemporalClient:
    def __init__(
        self, client: Client, task_queue: str = TASK_QUEUE, request_timeout_s: float = 5.0, continue_after_steps: int = 0,
        backstop_margin_s: float = BACKSTOP_MARGIN_S,
    ):
        self._client = client
        self._continue_after_steps = continue_after_steps  # an executor setting, not part of the agent
        self._backstop_margin_s = backstop_margin_s
        self._task_queue = task_queue
        self._request_timeout = timedelta(seconds=request_timeout_s)

    async def start(self, session_id: str, tenant: str, user: str, agent: AgentVersion, message: str) -> None:
        check_identifier(tenant, "tenant")
        check_identifier(user, "user")
        try:
            await self._client.start_workflow(
                WORKFLOW_NAME,
                SessionInput(session_id, tenant, agent, message, continue_after_steps=self._continue_after_steps, user=user),
                id=session_id,
                # A second start under an id still in Temporal's history is refused, even after the first session ended: the session log and the
                # audit trail key their records by it. This is a guard, not the guarantee. Temporal forgets a closed workflow after its retention,
                # and then it cannot see the old id; what keeps ids apart for good is that the manager makes each one from a full random uuid.
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                task_queue=self._task_queue,
                search_attributes=TypedSearchAttributes([
                    SearchAttributePair(TENANT_ID, tenant),
                    SearchAttributePair(STARTED_BY, user),
                ]),
                # The workflow enforces the active-run limit itself; this is the longer hard backstop.
                execution_timeout=timedelta(seconds=agent.active_limit_s + self._backstop_margin_s),
            )
        except RPCError as e:
            if e.status in AMBIGUOUS_STATUSES:  # the request may have reached the server before it failed
                raise StartOutcomeUnknown(session_id) from e
            raise  # a definite refusal (bad argument, no permission): nothing was started
        except asyncio.TimeoutError as e:
            raise StartOutcomeUnknown(session_id) from e
        # From here on the session exists. Nothing below may make start() look like it failed.
        try:
            await self._wait_until_visible(session_id)
        except (RPCError, asyncio.TimeoutError):
            pass  # visibility is only for the quota count; it will catch up

    async def _wait_until_visible(self, session_id: str) -> None:
        """Read-your-writes for the quota: return once a count by workflow id finds the new session.
        If it does not show up in time the session is still started; the quota just lags."""
        deadline = asyncio.get_running_loop().time() + VISIBILITY_WAIT_S
        while asyncio.get_running_loop().time() < deadline:
            if (await self._client.count_workflows(f'WorkflowId = "{session_id}"')).count:
                return
            await asyncio.sleep(VISIBILITY_POLL_S)

    async def count_running(self, tenant: str) -> int:
        """Running sessions of a tenant, from the server's visibility store."""
        check_identifier(tenant, "tenant")  # it goes into the query text
        result = await self._client.count_workflows(f'{TENANT_ID.name} = "{tenant}" AND ExecutionStatus = "Running"')
        return result.count

    async def list_sessions(self, tenant: str, limit: int) -> list[SessionSummary]:
        """A tenant's sessions from the visibility store, newest first. A session that ended normally needs
        one small read (its result) to say how it ended; those reads run together."""
        check_identifier(tenant, "tenant")  # it goes into the query text
        found = [w async for w in self._client.list_workflows(f'{TENANT_ID.name} = "{tenant}"', limit=limit)]

        async def summary(w) -> SessionSummary:
            if w.status == WorkflowExecutionStatus.COMPLETED:
                status = await self.status(w.id)
            else:
                status = TEMPORAL_STATUS[w.status]
            return SessionSummary(w.id, w.typed_search_attributes.get(STARTED_BY) or "", status)

        return list(await asyncio.gather(*(summary(w) for w in found)))

    async def owner(self, session_id: str) -> tuple[str, str] | None:
        try:
            desc = await self._client.get_workflow_handle(session_id).describe()
        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND:
                return None
            raise
        tenant, user = desc.typed_search_attributes.get(TENANT_ID), desc.typed_search_attributes.get(STARTED_BY)
        return (tenant, user) if tenant and user else None  # a workflow started some other way has no owner

    async def status(self, session_id: str) -> SessionStatus:
        try:
            desc = await self._client.get_workflow_handle(session_id).describe()
        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND:
                return SessionStatus.NOT_FOUND
            raise
        if desc.status == WorkflowExecutionStatus.COMPLETED:
            # The workflow returned normally: its result says how it ended. The result is small and
            # fixed in size (status, steps, counters), never the session's history, so this stays cheap
            # however long the session ran. Reading it is a server read; it needs no worker.
            result = await self._client.get_workflow_handle(session_id, result_type=SessionResult).result()
            return RESULT_STATUS[result.status]
        return TEMPORAL_STATUS[desc.status]

    async def counters(self, session_id: str) -> dict | None:
        # A query is answered by a worker, by replay if the workflow has already ended. With no worker
        # it would wait, so it is bounded; None means "cannot answer now", not "zero".
        try:
            result = await self._client.get_workflow_handle(session_id).query(
                QUERY_COUNTERS, result_type=Counters, rpc_timeout=self._request_timeout
            )
        except RPCError:
            return None
        return dataclasses.asdict(result)

    async def reply(self, session_id: str, step: int, text: str) -> None:
        await self._update(session_id, UPDATE_REPLY, ReplyUpdate(step, text))

    async def reject(self, session_id: str, step: int, reason: str) -> None:
        await self._update(session_id, UPDATE_REJECT, RejectUpdate(step, reason))

    async def _update(self, session_id: str, update, payload) -> None:
        """Send an update and wait for the workflow's verdict. The validator runs in a workflow task,
        which needs a worker, so the wait is bounded."""
        handle = self._client.get_workflow_handle(session_id)
        try:
            await handle.execute_update(update, payload, rpc_timeout=self._request_timeout)
        except WorkflowUpdateFailedError as e:
            if isinstance(e.cause, ApplicationError) and e.cause.type == "NotOpenStep":
                raise NotOpenStep(e.cause.message) from e
            raise
        except WorkflowUpdateRPCTimeoutOrCancelledError as e:  # no worker took it in time
            raise EngineUnavailable(f"session {session_id} did not answer in time") from e
        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND:  # the workflow has already completed
                raise SessionEnded(session_id) from e
            raise EngineUnavailable(f"session {session_id} did not answer: {e.message}") from e

    async def message(self, session_id: str, message_id: str, text: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(SIGNAL_MESSAGE, MessageSignal(message_id, text))

    async def stop(self, session_id: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(SIGNAL_STOP)
