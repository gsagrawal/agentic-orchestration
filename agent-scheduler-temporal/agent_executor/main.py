"""Run the agent executor (a Temporal worker) with sensible defaults.

    python -m agent_executor.main

Same as `python -m agent_executor.worker`, but nothing is required. The fake tool, sandbox and
notifier files go under .run/data, which is also where the demo looks for the effects ledger.
"""
import argparse
import asyncio
from datetime import timedelta

from agent_executor.worker import GRACEFUL_SHUTDOWN, run_worker
from shared.contract import TASK_QUEUE

DEFAULT_DATA_DIR = ".run/data"

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--address", default="localhost:7233")
    p.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    p.add_argument("--tool-delay", type=float, default=0.0, help="seconds each fake tool sleeps")
    p.add_argument("--task-queue", default=TASK_QUEUE)
    p.add_argument("--graceful-shutdown", type=float, default=GRACEFUL_SHUTDOWN.total_seconds())
    a = p.parse_args()
    print(f"agent executor: temporal={a.address} data-dir={a.data_dir}", flush=True)
    asyncio.run(run_worker(a.address, a.data_dir, a.tool_delay, a.task_queue, timedelta(seconds=a.graceful_shutdown)))
