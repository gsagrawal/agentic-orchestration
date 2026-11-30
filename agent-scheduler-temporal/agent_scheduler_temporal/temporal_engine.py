"""SessionEngine on Temporal: the only place the session manager's side touches Temporal.

Session id = workflow id. The manager is a Temporal *client*: it starts workflows and signals,
queries and describes them. It never runs workflow code (that is the worker, worker.py).
"""
import dataclasses
from datetime import timedelta

from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.service import RPCError, RPCStatusCode

from agent_scheduler_temporal.engine import EngineUnavailable, SessionStatus
from agent_scheduler_temporal.agent import AgentVersion
from agent_scheduler_temporal.models import TASK_QUEUE, MessageSignal, RejectSignal, ReplySignal, SessionInput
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
        self, client: Client, task_queue: str = TASK_QUEUE, query_timeout_s: float = 5.0, continue_after_steps: int = 0
    ):
        self._client = client
        self._continue_after_steps = continue_after_steps  # an executor setting, not part of the agent
        self._task_queue = task_queue
        self._query_timeout = timedelta(seconds=query_timeout_s)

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

    async def open_step(self, session_id: str) -> int | None:
        # A query is answered by a worker, so with none running it would wait: bound it.
        try:
            return await self._client.get_workflow_handle(session_id).query(
                AgentSession.open_step, rpc_timeout=self._query_timeout
            )
        except RPCError as e:
            raise EngineUnavailable(f"session {session_id} did not answer: {e.message}") from e

    async def counters(self, session_id: str) -> dict | None:
        # A query is answered by a worker, by replay if the workflow has already ended. With no worker
        # it would wait, so it is bounded; None means "cannot answer now", not "zero".
        try:
            result = await self._client.get_workflow_handle_for(AgentSession.run, session_id).query(
                AgentSession.counters, rpc_timeout=self._query_timeout
            )
        except RPCError:
            return None
        return dataclasses.asdict(result)

    async def reply(self, session_id: str, step: int, text: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(AgentSession.reply, ReplySignal(step, text))

    async def reject(self, session_id: str, step: int, reason: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(AgentSession.reject, RejectSignal(step, reason))

    async def message(self, session_id: str, message_id: str, text: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(AgentSession.message, MessageSignal(message_id, text))

    async def stop(self, session_id: str) -> None:
        await self._client.get_workflow_handle(session_id).signal(AgentSession.stop)
