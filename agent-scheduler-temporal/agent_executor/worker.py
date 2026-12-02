"""Worker process (agent-executor): hosts the AgentSession workflow and its activities.

Run as its own OS process so that `kill -9` is real:
    python -m agent_executor.worker --address localhost:7233 --data-dir /tmp/rt
The tool service and sandbox controller are FAKED and live in SQLite files under --data-dir,
shared by every worker process pointed at the same directory.
"""
import argparse
import asyncio
import logging
import os
import signal
from datetime import timedelta
from pathlib import Path

from temporalio.client import Client
from temporalio.worker import Worker

from agent_executor.activities import Activities
from session_log.factory import session_log_from_env
from shared.contract import TASK_QUEUE
from audit.kafka_config import KafkaSettings
from fakes.audit_publisher import FileAuditPublisher
from fakes.notifier import FakeNotifier
from fakes.sandbox import FakeSandboxController
from fakes.session_log import SqliteSessionLog
from tool_service.service import ToolService
from tool_service.tools import FakeTools
from agent_executor.workflow import AgentSession


# After a worker dies, the next workflow task for a session it was running is first offered to that
# worker's own ("sticky") queue and only falls back to the shared queue after this timeout. The SDK
# default is 10 s, which dominated recovery time in our first measurement. 2 s is an ASSUMPTION for
# tests; a shorter value makes a briefly slow worker lose its cached workflow sooner.
STICKY_TIMEOUT = timedelta(seconds=2)


# On SIGTERM the worker stops taking new tasks and gives running activities this long to finish before
# it cancels them. Cancelled work is retried elsewhere, which for a non-idempotent tool means "outcome
# unknown", so the value should cover the slowest tool (run_code's timeout is 30 s). ASSUMPTION for
# the PoC, not tuned; a deployment manager's own kill deadline (for example a pod's termination
# grace period) must be longer than this.
GRACEFUL_SHUTDOWN = timedelta(seconds=30)


def audit_from_env():
    """The audit publisher for this process. AUDIT_KAFKA_BOOTSTRAP: Kafka (see audit/kafka_config.py). AUDIT_FAKE_FILE: the file fake
    (one JSON line per event). Neither: no audit trail, and a warning says so, because a forgotten variable would otherwise mean
    unrecorded tool calls."""
    path, kafka = os.environ.get("AUDIT_FAKE_FILE"), KafkaSettings.from_env()
    if path and kafka:
        raise RuntimeError("both AUDIT_FAKE_FILE and AUDIT_KAFKA_BOOTSTRAP are set: choose one audit publisher")
    if kafka:
        from audit.kafka_publisher import KafkaAuditPublisher  # imported here so a worker without Kafka needs no client library

        return KafkaAuditPublisher(kafka)
    if not path:
        if os.environ.get("AUDIT_REQUIRED") == "1":  # the strict mode for a real deployment: no audit, no worker
            raise RuntimeError("AUDIT_REQUIRED=1 but no audit publisher is configured (AUDIT_KAFKA_BOOTSTRAP or AUDIT_FAKE_FILE)")
        logging.getLogger("agent_executor").warning("no audit publisher configured: tool calls are NOT being audited")
        return None
    return FileAuditPublisher(path)


def log_from_env_or_fake(root: Path):
    """The session log is where the model's context comes from, so a worker always has one. SESSION_LOG_DSN: Postgres. Without it, a
    SQLite file under the data directory that every worker process on that directory shares (a laptop and the tests, not production)."""
    log = session_log_from_env()
    if log is not None:
        return log
    logging.getLogger("agent_executor").warning("SESSION_LOG_DSN is not set: the conversation is kept in a local SQLite fake, not a real session log")
    return SqliteSessionLog(str(root / "session_log.db"))


def build_activities(data_dir: str, tool_delay_s: float = 0.0) -> Activities:
    root = Path(data_dir)
    root.mkdir(parents=True, exist_ok=True)
    audit = audit_from_env()  # first: it can refuse to start, and then no connection pool has been opened yet
    try:
        return Activities(
            ToolService(str(root / "tools.db"), tools=FakeTools(delay_s=tool_delay_s)),
            FakeSandboxController(str(root / "sandbox.db")),
            FakeNotifier(str(root / "notifier.db")),
            session_log=log_from_env_or_fake(root),
            audit=audit,  # None unless an audit publisher is configured
        )
    except BaseException:
        if audit is not None:  # setting up the session log failed: do not leave a producer (and its buffered events) behind
            audit.close()
        raise


async def run_worker(
    address: str, data_dir: str, tool_delay_s: float = 0.0, task_queue: str = TASK_QUEUE,
    graceful_shutdown: timedelta = GRACEFUL_SHUTDOWN,
) -> None:
    client = await Client.connect(address)
    acts = build_activities(data_dir, tool_delay_s)
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):  # a polite stop; kill -9 is the case the tests use
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    try:
        async with Worker(
            client, task_queue=task_queue, workflows=[AgentSession], activities=acts.all,
            sticky_queue_schedule_to_start_timeout=STICKY_TIMEOUT,
            graceful_shutdown_timeout=graceful_shutdown,
        ):
            await stop.wait()
    finally:
        # Activities do their blocking I/O in threads that cannot be interrupted. Let those finish before the connection pool and the
        # audit producer are closed under them (a result entry or an audit event could otherwise be lost after the tool ran).
        await asyncio.get_running_loop().shutdown_default_executor(timeout=30)
        acts.close()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--address", default="localhost:7233")
    p.add_argument("--data-dir", required=True)
    p.add_argument("--tool-delay", type=float, default=0.0, help="seconds each fake tool sleeps (lets a kill land mid-call)")
    p.add_argument("--task-queue", default=TASK_QUEUE)
    p.add_argument("--graceful-shutdown", type=float, default=GRACEFUL_SHUTDOWN.total_seconds(),
                   help="seconds a running tool call may keep going after SIGTERM before it is cancelled")
    args = p.parse_args()
    asyncio.run(run_worker(args.address, args.data_dir, args.tool_delay, args.task_queue, timedelta(seconds=args.graceful_shutdown)))
