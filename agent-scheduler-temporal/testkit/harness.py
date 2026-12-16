"""Spawns agent_executor.worker as real OS processes. Used by the integration tests, the chaos
test and the benchmark."""
import os
import subprocess
import sys
import uuid


class WorkerProcesses:
    """Spawns agent_executor.worker as real OS processes on one task queue and data dir."""

    def __init__(self, address: str, data_dir: str, quiet: bool = False):
        self.quiet = quiet  # worker output goes to <data_dir>/workers.log instead of the terminal (live demos)
        self.address = address
        self.data_dir = str(data_dir)
        self.task_queue = f"q-{uuid.uuid4().hex[:8]}"
        self.procs: list[subprocess.Popen] = []

    def spawn(self, tool_delay: float = 0.0, fault: str | None = None, graceful_shutdown: float | None = None) -> subprocess.Popen:
        """fault="<point>:<kill|stop>" arms tool_service.fault in that process only."""
        env = dict(os.environ)
        # The test workers share the SQLite session log in their data directory, whatever the environment says: the tests that read the
        # conversation back (tests/helpers.py, testkit/chaos.py) read that file.
        env.pop("SESSION_LOG_DSN", None)
        env["SESSION_LOG_REQUIRED"] = "0"  # (strict mode would refuse to start without the DSN just removed)
        if fault:
            env["AGENT_FAULT"] = fault
            env["AGENT_FAULT_FILE"] = os.path.join(self.data_dir, f"fault-{uuid.uuid4().hex[:6]}")
        command = [sys.executable, "-m", "agent_executor.worker", "--address", self.address, "--data-dir", self.data_dir,
                   "--task-queue", self.task_queue, "--tool-delay", str(tool_delay)]
        if graceful_shutdown is not None:
            command += ["--graceful-shutdown", str(graceful_shutdown)]
        out = open(os.path.join(self.data_dir, "workers.log"), "a") if self.quiet else None
        proc = subprocess.Popen(command, env=env, stdout=out, stderr=out)
        proc.fault_file = env.get("AGENT_FAULT_FILE")
        self.procs.append(proc)
        return proc

    def cleanup(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                p.kill()  # also ends a SIGSTOPped process
            p.wait()
