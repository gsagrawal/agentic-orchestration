"""SessionEngine on Temporal: the only place the session manager's side touches Temporal.

Session id = workflow id. The manager is a Temporal *client*: it starts workflows and signals,
queries and describes them. It never runs workflow code (that is the worker, worker.py).
"""
import dataclasses
from datetime import timedelta

from temporalio.client import (
    Client, WorkflowExecutionStatus, WorkflowUpdateFailedError, WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from agent_scheduler_temporal.engine import EngineUnavailable, NotOpenStep, SessionEnded, SessionStatus
from agent_scheduler_temporal.agent import AgentVersion
from agent_scheduler_temporal.models import TASK_QUEUE, MessageSignal, RejectUpdate, ReplyUpdate, SessionInput
from agent_scheduler_temporal.workflow import AgentSession


# How a workflow that returned normally ended: SessionResult.status (see models.py).
RESULT_STATUS = {
    "finished": SessionStatus.FINISHED,
    "step_cap": SessionStatus.STEP_CAP,
    "stopped": SessionStatus.STOPPED,
    "expired": SessionStatus.EXPIRED,
    "rejected": SessionStatus.REJECTED,
}
# Temporal's own end states for a workflow that did not return. TERMINATED (an operator killed it) is
# reported as failed; CONTINUED_AS_NEW cannot be seen by id (that is the latest run) but is still running.
TEMPORAL_STATUS = {
    WorkflowExecutionStatus.RUNNING: SessionStatus.RUNNING,
    WorkflowExecutionStatus.CONTINUED_AS_NEW: SessionStatus.RUNNING,
    WorkflowExecutionStatus.FAILED: SessionStatus.FAILED,
    WorkflowExecutionStatus.TIMED_OUT: SessionStatus.TIMED_OUT,
    WorkflowExecutionStatus.CANCELED: SessionStatus.STOPPED,
    WorkflowExecutionStatus.TERMINATED: SessionStatus.FAILED,
}


class TemporalEngine:
    def __init__(
        self, client: Client, task_queue: str = TASK_QUEUE, request_timeout_s: float = 5.0, continue_after_steps: int = 0
    ):
        self._client = client
        self._continue_after_steps = continue_after_steps  # an executor setting, not part of the agent
        self._task_queue = task_queue
        self._request_timeout = timedelta(seconds=request_timeout_s)

    async def start(self, session_id: str, tenant: str, agent: AgentVersion, message: str) -> None:
        await self._client.start_workflow(
            AgentSession.run,
            SessionInput(session_id, tenant, agent, message, continue_after_steps=self._continue_after_steps),
            id=session_id,
            task_queue=self._task_queue,
            # The active-run limit is Temporal's workflow execution timeout (see models.AgentVersion).
            execution_timeout=timedelta(seconds=agent.active_limit_s),
        )

    async def status(self, session_id: str) -> SessionStatus:
        try:
            desc = await self._client.get_workflow_handle(session_id).describe()
        except RPCError as e:
            if e.status == RPCStatusCode.NOT_FOUND:
                return SessionStatus.NOT_FOUND
            raise
        if desc.status == WorkflowExecutionStatus.COMPLETED:
            # The workflow returned normally: its result says how it ended. Reading the result of a
            # completed workflow is a history read; it needs no worker.
            result = await self._client.get_workflow_handle_for(AgentSession.run, session_id).result()
            return RESULT_STATUS[result.status]
        return TEMPORAL_STATUS[desc.status]

    async def counters(self, session_id: str) -> dict | None:
        # A query is answered by a worker, by replay if the workflow has already ended. With no worker
        # it would wait, so it is bounded; None means "cannot answer now", not "zero".
        try:
            result = await self._client.get_workflow_handle_for(AgentSession.run, session_id).query(
                AgentSession.counters, rpc_timeout=self._request_timeout
            )
        except RPCError:
            return None
        return dataclasses.asdict(result)

    async def reply(self, session_id: str, step: int, text: str) -> None:
        await self._update(session_id, AgentSession.reply, ReplyUpdate(step, text))

    async def reject(self, session_id: str, step: int, reason: str) -> None:
        await self._update(session_id, AgentSession.reject, RejectUpdate(step, reason))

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
        await self._client.get_workflow_handle(session_id).signal(AgentSession.message, MessageSignal(message_id, text))

    async def stop(self, session_id: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(AgentSession.stop)
