"""Run a local Temporal dev server in the foreground (downloaded by the temporalio package on first use).

    python -m scripts.temporal_server            # localhost:7233, UI on http://localhost:8233
"""
import argparse
import asyncio
import signal

from temporalio.testing import WorkflowEnvironment


async def main(port: int) -> None:
    async with await WorkflowEnvironment.start_local(port=port, ui=True):  # UI on port + 1000
        print(f"temporal dev server ready on localhost:{port}, UI at http://localhost:{port + 1000}", flush=True)
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):  # a clean stop also stops the server process it started
            asyncio.get_running_loop().add_signal_handler(sig, stop.set)
        await stop.wait()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=7233)
    asyncio.run(main(p.parse_args().port))
