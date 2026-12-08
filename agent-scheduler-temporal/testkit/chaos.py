"""Chaos harness: N sessions across M real worker processes while workers are SIGKILLed at random
times and replaced. Everything the invariants need is read back from the shared SQLite files.

Used by tests/test_chaos.py and scripts/bench.py. Needs a Temporal dev server.
"""
import asyncio
import random
import signal
import time
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

from temporalio.client import Client, RPCTimeoutOrCancelledError, WorkflowUpdateFailedError
from temporalio.service import RPCError

from testkit.harness import WorkerProcesses
from shared.agent import AgentVersion
from testkit.invariants import SessionOutcome
from shared.contract import ReplyUpdate, SessionInput
from fakes.notifier import FakeNotifier
from fakes.sandbox import FakeSandboxController
from agent_executor.session_log.context import build_context
from agent_executor.config import ExecutorSettings
from agent_executor.worker import open_log_or_local_fake
from tool_service.service import ToolService
from agent_executor.workflow import AgentSession
from shared.tool_catalog import TOOL_CATALOG

ALL_GRANTS = ["read", "write", "code", "email"]


def _agent(name, script, **kw) -> AgentVersion:
    return AgentVersion(name, 1, list(TOOL_CATALOG.values()), ALL_GRANTS, kw.pop("step_cap", 30), script, **kw)


def _t(tool, **args):
    return {"do": "tool", "tool": tool, "args": args}


FINISH = {"do": "finish"}
# One of each kind of session. The executor setting continue_after_steps is short for two of them,
# so continue-as-new happens under kills.
CONTINUE_AFTER_STEPS = {"idempotent": 2, "code": 3}
CHAOS_AGENTS: dict[str, AgentVersion] = {
    "idempotent": _agent("idempotent", [_t("set_value"), _t("lookup"), _t("set_value"), FINISH]),
    "non-idempotent": _agent("non-idempotent", [_t("send_email"), _t("lookup"), _t("send_email"), FINISH]),
    "code": _agent("code", [_t("run_code"), _t("lookup"), _t("run_code"), FINISH]),
    "asks-and-gets-answer": _agent("asks-and-gets-answer", [_t("lookup"), {"do": "ask_human", "question": "ok?"}, _t("send_email"), FINISH]),
    "asks-and-expires": _agent("asks-and-expires", [{"do": "ask_human", "question": "ok?"}, FINISH], wait_expiry_s=3.0),
    "poison": _agent("poison", [_t("lookup")], loop=True, step_cap=15),
}
KINDS = list(CHAOS_AGENTS)


@dataclass
class ChaosReport:
    results: dict[str, SessionOutcome]
    agent_of: dict[str, AgentVersion]
    kills: int
    elapsed_s: float
    tools: ToolService
    sandbox: FakeSandboxController
    notifier: FakeNotifier


async def _answer_when_asked(client: Client, sid: str, step: int) -> None:
    """Replies once the session is waiting at `step`. The update is refused until the session asks
    (and needs a live worker, so it can time out while workers are being killed); keep trying."""
    handle = client.get_workflow_handle_for(AgentSession.run, sid)
    while True:
        try:
            await handle.execute_update(AgentSession.reply, ReplyUpdate(step, "yes"), rpc_timeout=timedelta(seconds=5))
            return
        except WorkflowUpdateFailedError:
            pass  # not waiting at that step yet
        except (RPCError, RPCTimeoutOrCancelledError):
            pass  # no worker answered in time (a timeout is not an RPCError in the SDK)
        await asyncio.sleep(0.3)


async def run_chaos(
    client: Client, address: str, data_dir: str, n_sessions: int, n_workers: int, seed: int,
    tool_delay_s: float = 0.3, kill_gap_s: tuple[float, float] = (2.0, 5.0), timeout_s: float = 300,
) -> ChaosReport:
    rng = random.Random(seed)
    workers = WorkerProcesses(address, data_dir)
    live = [workers.spawn(tool_delay=tool_delay_s) for _ in range(n_workers)]
    start = time.monotonic()
    handles, agent_of, answerers = {}, {}, []
    try:
        for i in range(n_sessions):
            agent = CHAOS_AGENTS[KINDS[i % len(KINDS)]]
            sid = f"chaos-{seed}-{i}"
            agent_of[sid] = agent
            handles[sid] = await client.start_workflow(
                AgentSession.run,
                SessionInput(sid, "tenant-1", agent, "go", continue_after_steps=CONTINUE_AFTER_STEPS.get(agent.agent_id, 0)),
                id=sid, task_queue=workers.task_queue,
            )
            if agent.agent_id == "asks-and-gets-answer":
                answerers.append(asyncio.create_task(_answer_when_asked(client, sid, step=1)))

        kills = 0
        all_done = asyncio.ensure_future(asyncio.gather(*(h.result() for h in handles.values())))
        while not all_done.done():
            await asyncio.wait({all_done}, timeout=rng.uniform(*kill_gap_s))
            if all_done.done():
                break
            for t in answerers:
                if t.done() and t.exception():  # a crashed answerer would otherwise look like a hung session
                    raise t.exception()
            victim = rng.choice(live)
            victim.send_signal(signal.SIGKILL)
            victim.wait()
            live.remove(victim)
            live.append(workers.spawn(tool_delay=tool_delay_s))  # replace it: M workers again
            kills += 1
            if time.monotonic() - start > timeout_s:
                raise TimeoutError(f"{n_sessions} sessions did not finish in {timeout_s} s")
        # The workflow's result is small; the conversation is in the session log, which is opened the way the workers opened it
        # (Postgres if SESSION_LOG_DSN is in the environment they inherited, else the SQLite file they share).
        log = await open_log_or_local_fake(ExecutorSettings(), Path(data_dir))
        try:
            results = {}
            for (sid, handle), result in zip(handles.items(), all_done.result()):
                results[sid] = SessionOutcome(result.status, result.steps, build_context(await log.read("tenant-1", sid), use_summary=False))
        finally:
            await log.close()
    finally:
        for t in answerers:
            t.cancel()
        workers.cleanup()
    return ChaosReport(
        results, agent_of, kills, time.monotonic() - start,
        ToolService(f"{data_dir}/tools.db"), FakeSandboxController(f"{data_dir}/sandbox.db"), FakeNotifier(f"{data_dir}/notifier.db"),
    )
