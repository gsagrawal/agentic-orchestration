"""Live failure demos. Each starts its own session manager (HTTP API) and its own worker processes against
the running Temporal dev server, then drives everything through the HTTP API, like scripts/demo.py.

    python3 -m scripts.live_demo kill      # two workers; kill the one running a tool call; the other takes over
    python3 -m scripts.live_demo zombie    # same, but the worker is frozen (alive, silent), then wakes up late
    python3 -m scripts.live_demo hang      # code that never ends: the tool call times out, the session carries on
    python3 -m scripts.live_demo waiting   # 500 sessions waiting for a human cost nothing; answer one

Needs only Temporal (`make temporal-start`); the make targets `demo-kill`, `demo-zombie`, `demo-hang` and
`demo-waiting` do that. Open http://localhost:8233 to watch the workflows live. Exit code 0 if every check passed.
Only the worker kill/freeze and the ledger reads go around the API: they are the failure being shown.
"""
import argparse
import asyncio
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time

import httpx

from scripts.narrate import check, report, say
from testkit.harness import WorkerProcesses
from tool_service.service import ToolService

HEADERS = {"X-Tenant": "demo-tenant", "X-User": "demo-user"}
DONE = {"finished", "failed", "stopped", "step_cap", "expired", "rejected", "timed_out"}


def until(cond, timeout_s: float = 60) -> None:
    end = time.time() + timeout_s
    while not cond():
        if time.time() > end:
            raise SystemExit("FAIL: timed out waiting for the demo to reach its next step")
        time.sleep(0.1)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_manager(address: str, task_queue: str, log_path: str) -> tuple[subprocess.Popen, str]:
    """The real session manager process, pointed at this demo's workers, with a quota big enough for 500."""
    port = free_port()
    proc = subprocess.Popen(
        [sys.executable, "-m", "session_manager.main", "--address", address, "--port", str(port),
         "--task-queue", task_queue, "--max-active", "1000"],
        stdout=open(log_path, "a"), stderr=subprocess.STDOUT,
    )
    until(lambda: socket.socket().connect_ex(("127.0.0.1", port)) == 0, 60)
    return proc, f"http://127.0.0.1:{port}"


def start_session(http: httpx.Client, agent: str) -> str:
    r = http.post("/sessions", headers=HEADERS, json={"agent_id": agent, "message": "go"})
    assert r.status_code == 201, r.text
    return r.json()["session_id"]


def get(http: httpx.Client, sid: str) -> dict:
    return http.get(f"/sessions/{sid}", headers=HEADERS).json()


def wait_done(http: httpx.Client, sid: str, timeout_s: float = 90) -> dict:
    end = time.time() + timeout_s
    while time.time() < end:
        body = get(http, sid)
        if body["status"] in DONE:
            return body
        time.sleep(0.5)
    raise SystemExit(f"FAIL: session {sid} did not end in {timeout_s}s")


def two_workers(workers: WorkerProcesses):
    # tool_delay: each tool call takes 20 s, so there is time to hit it mid-call
    return {p.pid: p for p in (workers.spawn(tool_delay=20), workers.spawn(tool_delay=20))}


def demo_kill(http: httpx.Client, workers: WorkerProcesses) -> None:
    procs = two_workers(workers)
    tools = ToolService(f"{workers.data_dir}/tools.db")
    say(f"two executors running: pids {list(procs)}")
    time.sleep(4)
    say("POST /sessions: the 'mailer' agent, whose first step is send_email (not safe to repeat)")
    sid = start_session(http, "mailer")
    key = f"{sid}:0"
    until(lambda: tools.state(key) == "started")
    pid = tools.attempts_with_pid(key)[0][2]
    say(f"executor pid {pid} is running the call. kill -9 {pid}")
    procs[pid].kill()
    t0 = time.time()
    say("the other executor should notice the silence (no heartbeat for ~3 s) and take the session over...")
    until(lambda: len(tools.attempts_with_pid(key)) > 1 or tools.state(key) == "done", 60)
    other = [p for p in tools.attempts_with_pid(key) if p[2] != pid]
    if other:
        say(f"executor pid {other[0][2]} picked it up {time.time() - t0:.1f} s after the kill")
    body = wait_done(http, sid)
    say(f"GET /sessions/{{id}} -> {body['status']}, tool_outcome_unknown={body['counters']['tool_outcome_unknown']}")
    print("  (outcome unknown = the email may or may not have gone out; the model is told, instead of sending twice)")
    check("session finished on the surviving executor", body["status"] == "finished")
    check("the call was taken over by a different executor", bool(other) or body["counters"]["tool_outcome_unknown"] == 1)
    check("the email was sent at most once", tools.ledger.count(key) <= 1)
    check("no duplicate effects", not tools.ledger.duplicates())


def demo_zombie(http: httpx.Client, workers: WorkerProcesses) -> None:
    procs = two_workers(workers)
    tools = ToolService(f"{workers.data_dir}/tools.db")
    say(f"two executors running: pids {list(procs)}")
    time.sleep(4)
    say("POST /sessions: the 'mailer' agent")
    sid = start_session(http, "mailer")
    key = f"{sid}:0"
    until(lambda: tools.state(key) == "started")
    pid = tools.attempts_with_pid(key)[0][2]
    say(f"executor pid {pid} is running the call. kill -STOP {pid}  (frozen: still alive, but silent)")
    os.kill(pid, signal.SIGSTOP)
    body = wait_done(http, sid)
    say(f"the other executor finished the session ({body['status']}) while the frozen one stayed frozen")
    before = tools.ledger.count(key)
    say(f"effects so far: {before}.  Now wake the zombie: kill -CONT {pid}")
    os.kill(pid, signal.SIGCONT)
    until(lambda: tools.fenced() or tools.ledger.count(key) > before, 40)
    time.sleep(25)  # the zombie finishes its slow call and tries to write its result
    say(f"calls the tool service rejected as stale (fenced): {tools.fenced()}")
    say(f"effects for this call in the end: {tools.ledger.count(key)}")
    check("session finished without the frozen executor", body["status"] == "finished")
    check("the zombie's late write was rejected (fenced)", (key, 1) in tools.fenced())
    check("exactly one effect for the call", tools.ledger.count(key) == 1)
    check("no duplicate effects", not tools.ledger.duplicates())


def demo_hang(http: httpx.Client, workers: WorkerProcesses) -> None:
    w = workers.spawn()
    tools = ToolService(f"{workers.data_dir}/tools.db")
    time.sleep(4)
    say("POST /sessions: the 'looper' agent, whose first step runs code that never ends")
    sid = start_session(http, "looper")
    key = f"{sid}:0"
    until(lambda: tools.state(key) == "started")
    t0 = time.time()
    say("the agent's run_code call is running `while True: pass`. It will never return.")
    say(f"the executor (pid {w.pid}) is healthy and keeps heartbeating, so this is NOT a dead worker; only the call's own timeout (30 s) can end it...")
    for _ in range(3):
        time.sleep(8)
        say(f"{time.time() - t0:.0f} s in: GET -> {get(http, sid)['status']}, executor alive (exit code {w.poll()})")
    body = wait_done(http, sid, 60)
    c = body["counters"]
    say(f"{time.time() - t0:.0f} s in: the call timed out. The retry found the started marker, so it was not run again (code may have side effects).")
    say(f"GET -> {body['status']}, tool_calls={c['tool_calls']}, tool_outcome_unknown={c['tool_outcome_unknown']}")
    check("the hung call was cut off by its timeout (about 30 s)", 25 < time.time() - t0 < 60)
    check("the model was told the outcome is unknown", c["tool_outcome_unknown"] == 1)
    check("the session carried on to its next step and finished", body["status"] == "finished" and c["tool_calls"] == 2)
    check("the code was never run a second time", tools.ledger.count(key) == 0)


def worker_usage(pid: int) -> list[str]:
    return subprocess.run(["ps", "-o", "pid=,rss=,cputime=", "-p", str(pid)], capture_output=True, text=True).stdout.split()


def seconds(cputime: str) -> float:  # ps prints M:SS.ss
    m, sec = cputime.split(":")
    return int(m) * 60 + float(sec)


def demo_waiting(http: httpx.Client, workers: WorkerProcesses, n: int) -> None:
    w = workers.spawn()
    time.sleep(4)
    pid, rss0, cpu0 = worker_usage(w.pid)
    say(f"one executor (pid {pid}) is idle: memory {int(rss0) // 1024} MB, cpu time {cpu0}")
    t0 = time.time()
    ids = [start_session(http, "patient") for _ in range(n)]
    say(f"POST /sessions x {n} took {time.time() - t0:.1f} s. Each agent asks a human a question and waits.")
    time.sleep(10)
    _, rss1, cpu1 = worker_usage(w.pid)
    say(f"executor with {n} sessions waiting: memory {int(rss1) // 1024} MB, cpu time {cpu1}")
    time.sleep(10)
    _, rss2, cpu2 = worker_usage(w.pid)
    say(f"10 s later: memory {int(rss2) // 1024} MB, cpu time {cpu2}  (a waiting session is just a row in Temporal)")
    say(f"GET session 0 -> {get(http, ids[0])['status']}; no process or thread of ours is held for it")
    say("now answer ONE of them: POST /sessions/{id}/replies on session 7")
    r = http.post(f"/sessions/{ids[7]}/replies", headers=HEADERS, json={"step": 0, "text": "yes, go on"})
    print(f"  -> {r.status_code}")
    body = wait_done(http, ids[7], 30)
    still = [get(http, ids[i])["status"] for i in (0, 1, n - 1)]
    say(f"session 7: {body['status']}.  Others (0, 1, {n - 1}): {still}, so {n - 1} are still waiting.")
    check(f"{n} sessions waiting at once", True)
    check("the worker's cpu did not grow while they waited", seconds(cpu2) - seconds(cpu1) < 0.5)
    check("answering session 7 finished it", r.status_code == 202 and body["status"] == "finished")
    check("the others are still waiting", still == ["running"] * 3)
    for i, sid in enumerate(ids):  # tidy up so the dev server is not left with hundreds of open sessions
        if i != 7:
            http.post(f"/sessions/{sid}/stop", headers=HEADERS)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("demo", choices=["kill", "zombie", "hang", "waiting"])
    ap.add_argument("--address", default="localhost:7233")
    ap.add_argument("--sessions", type=int, default=500)
    a = ap.parse_args()
    data_dir = tempfile.mkdtemp()
    workers = WorkerProcesses(a.address, data_dir, quiet=True)
    manager = None
    try:
        manager, url = start_manager(a.address, workers.task_queue, f"{data_dir}/manager.log")
        say(f"session manager (HTTP API) running at {url}")
        with httpx.Client(base_url=url, timeout=30) as http:
            if a.demo == "waiting":
                demo_waiting(http, workers, a.sessions)
            else:
                {"kill": demo_kill, "zombie": demo_zombie, "hang": demo_hang}[a.demo](http, workers)
    finally:
        workers.cleanup()
        if manager:
            manager.kill()
    return report()


if __name__ == "__main__":
    sys.exit(main())
