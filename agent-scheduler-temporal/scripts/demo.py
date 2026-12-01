"""Demos: real HTTP calls to the session manager, narrated, then checked. Exit code 0 if every check passed.

Against the three servers (`make demo*` starts them if needed and leaves them running; `make servers-stop` stops them):
    python3 -m scripts.demo run        # an agent that runs to the end by itself
    python3 -m scripts.demo hitl       # an agent that stops to ask a human, then continues after a reply
    python3 -m scripts.demo reject     # the human says no: the session ends as "rejected"
    python3 -m scripts.demo stop       # stop a session that is waiting for a human
    python3 -m scripts.demo messages   # extra messages do not answer the question; duplicates and late ones

Failure demos. Each starts its own session manager and its own worker processes against Temporal
(`make temporal-start`), then drives everything through the HTTP API. Only the worker kill/freeze and the
tool-service ledger reads go around the API: they are the failure being shown. Open http://localhost:8233 to watch.
    python3 -m scripts.demo kill       # two workers; kill the one running a tool call; the other takes over
    python3 -m scripts.demo zombie     # same, but the worker is frozen (alive, silent), then wakes up late
    python3 -m scripts.demo hang       # code that never ends: the tool call times out, the session carries on
    python3 -m scripts.demo waiting    # 500 sessions waiting for a human cost nothing; answer one
    python3 -m scripts.demo active     # 500 sessions all running tool calls at once, on two executors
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

from agent_executor.main import DEFAULT_DATA_DIR
from testkit.harness import WorkerProcesses
from tool_service.service import ToolService

CHECKS: list[tuple[str, bool]] = []


def say(msg: str) -> None:
    print(f"\n>>> {msg}", flush=True)


def check(name: str, ok: bool) -> None:
    CHECKS.append((name, ok))


def report() -> int:
    print()
    for name, ok in CHECKS:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    ok = all(ok for _, ok in CHECKS)
    print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1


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


def start_session(http: httpx.Client, agent: str, show: bool = True) -> str:
    r = http.post("/sessions", headers=HEADERS, json={"agent_id": agent, "message": "go"})
    assert r.status_code == 201, r.text
    if show:  # search the logs and the Temporal UI (http://localhost:8233) for this id
        print(f"  session_id = {r.json()['session_id']}", flush=True)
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


def post(http: httpx.Client, path: str, body: dict | None = None, user: str = "demo-user") -> httpx.Response:
    return http.post(path, headers={**HEADERS, "X-User": user}, json=body)


def start_and_wait_for_question(http: httpx.Client, agent: str = "asker") -> str:
    say(f"POST /sessions: the '{agent}' agent. Its first step is a question for a human, so it waits; no tool has run.")
    sid = start_session(http, agent)
    time.sleep(2)
    body = get(http, sid)
    print(f"  GET -> {body['status']}, tool_calls={body['counters']['tool_calls']}")
    check("waiting for the human: running, no tool ran", body["status"] == "running" and body["counters"]["tool_calls"] == 0)
    return sid


def demo_run(http: httpx.Client, data_dir: str, hitl: bool) -> None:
    agent = "asker" if hitl else "researcher"
    if hitl:
        sid = start_and_wait_for_question(http, agent)
        say("someone else tries to answer: refused, only the user who started the session may")
        r = post(http, f"/sessions/{sid}/replies", {"step": 0, "text": "yes"}, user="someone-else")
        print(f"  -> {r.status_code}")
        check("another user's reply refused (403)", r.status_code == 403)
        say("the right user answers: POST /sessions/{id}/replies")
        r = post(http, f"/sessions/{sid}/replies", {"step": 0, "text": "yes, proceed"})
        print(f"  -> {r.status_code} {r.json()}")
        check("reply accepted (202)", r.status_code == 202)
    else:
        say(f"POST /sessions: the '{agent}' agent runs to the end by itself")
        sid = start_session(http, agent)
    say("wait for the session to end")
    body = wait_done(http, sid)
    print(f"  GET -> {body}")
    expected = 1 if hitl else 3
    check("session finished", body["status"] == "finished")
    check("no tool errors", body["counters"]["tool_errors"] == 0 and body["counters"]["tool_outcome_unknown"] == 0)
    check(f"{expected} tool call(s) ran", body["counters"]["tool_calls"] == expected)
    say("check the tool service's ledger: every effect exactly once")
    ledger = ToolService(f"{data_dir}/tools.db").ledger
    mine = {k: n for k, n in ledger.counts().items() if k.startswith(f"{sid}:")}
    print(f"  effects per step: {mine}")
    check("every effect happened exactly once", bool(mine) and all(n == 1 for n in mine.values()))
    check("no duplicate effects in the ledger", not ledger.duplicates())


def demo_reject(http: httpx.Client) -> None:
    sid = start_and_wait_for_question(http)
    say("the human says no: POST /sessions/{id}/rejections")
    r = post(http, f"/sessions/{sid}/rejections", {"step": 0, "reason": "not allowed"})
    print(f"  -> {r.status_code}")
    body = wait_done(http, sid)
    print(f"  GET -> {body['status']}, tool_calls={body['counters']['tool_calls']}")
    say("answer or reject again after the end: refused")
    again = post(http, f"/sessions/{sid}/replies", {"step": 0, "text": "too late"})
    print(f"  reply after the end -> {again.status_code}")
    check("rejection accepted (202)", r.status_code == 202)
    check("session ended as rejected", body["status"] == "rejected")
    check("the tool never ran", body["counters"]["tool_calls"] == 0)
    check("a reply to an ended session is refused (410)", again.status_code == 410)


def demo_stop(http: httpx.Client) -> None:
    sid = start_and_wait_for_question(http)
    say("someone else tries to stop it: refused")
    r = post(http, f"/sessions/{sid}/stop", user="someone-else")
    print(f"  -> {r.status_code}")
    check("another user cannot stop it (403)", r.status_code == 403)
    say("the user stops it while it waits: POST /sessions/{id}/stop")
    r = post(http, f"/sessions/{sid}/stop")
    print(f"  -> {r.status_code}")
    body = wait_done(http, sid)
    print(f"  GET -> {body['status']}, tool_calls={body['counters']['tool_calls']}")
    again = post(http, f"/sessions/{sid}/stop")
    late = post(http, f"/sessions/{sid}/replies", {"step": 0, "text": "too late"})
    print(f"  stop again -> {again.status_code}, reply after the end -> {late.status_code}")
    check("stop accepted (202)", r.status_code == 202)
    check("the waiting session ended as stopped, without a reply", body["status"] == "stopped")
    check("the tool never ran", body["counters"]["tool_calls"] == 0)
    check("stop or reply after the end is refused (410)", again.status_code == 410 and late.status_code == 410)


def demo_messages(http: httpx.Client) -> None:
    sid = start_and_wait_for_question(http)
    say("send a message while it waits: POST /sessions/{id}/messages (twice, same message_id)")
    first = post(http, f"/sessions/{sid}/messages", {"message_id": "m1", "text": "extra context"})
    dup = post(http, f"/sessions/{sid}/messages", {"message_id": "m1", "text": "extra context"})
    print(f"  -> {first.status_code}, repeat -> {dup.status_code} (the repeat is dropped)")
    time.sleep(2)
    body = get(http, sid)
    print(f"  GET -> {body['status']}, tool_calls={body['counters']['tool_calls']}")
    say("a message does not answer the question: the session is still waiting. Now answer it.")
    r = post(http, f"/sessions/{sid}/replies", {"step": 0, "text": "yes"})
    done = wait_done(http, sid)
    print(f"  reply -> {r.status_code}; GET -> {done['status']}, tool_calls={done['counters']['tool_calls']}")
    late = post(http, f"/sessions/{sid}/messages", {"message_id": "m2", "text": "too late"})
    print(f"  message after the end -> {late.status_code}")
    check("messages accepted (202), the repeated id too", first.status_code == 202 and dup.status_code == 202)
    check("the message did not answer the question (still waiting)", body["status"] == "running" and body["counters"]["tool_calls"] == 0)
    check("after the reply the session finished", done["status"] == "finished" and done["counters"]["tool_calls"] == 1)
    check("a message to an ended session is refused (410)", late.status_code == 410)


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
    mid = get(http, sid)
    say(f"GET /sessions/{{id}} right after the kill -> {mid['status']}, tool_calls={mid['counters']['tool_calls'] if mid['counters'] else 'no answer yet'}")
    print("  (still running: the send_email step is in progress, nothing has failed; the session has not moved on)")
    check("right after the kill the session is still running, its tool call not counted yet", mid["status"] == "running" and not (mid["counters"] or {}).get("tool_calls"))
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
    ids = [start_session(http, "patient", show=False) for _ in range(n)]
    say(f"POST /sessions x {n} took {time.time() - t0:.1f} s. Each agent asks a human a question and waits.")
    time.sleep(10)
    _, rss1, cpu1 = worker_usage(w.pid)
    say(f"executor with {n} sessions waiting: memory {int(rss1) // 1024} MB, cpu time {cpu1}")
    time.sleep(10)
    _, rss2, cpu2 = worker_usage(w.pid)
    say(f"10 s later: memory {int(rss2) // 1024} MB, cpu time {cpu2}  (a waiting session is just a row in Temporal)")
    say(f"GET session 0 -> {get(http, ids[0])['status']}; no process or thread of ours is held for it")
    listed = http.get("/sessions", headers=HEADERS).json()["sessions"]
    say(f"GET /sessions (list all of the tenant's sessions) -> {len(listed)} listed, {sum(s['status'] == 'running' for s in listed)} running")
    say("now answer ONE of them: POST /sessions/{id}/replies on session 7")
    r = http.post(f"/sessions/{ids[7]}/replies", headers=HEADERS, json={"step": 0, "text": "yes, go on"})
    print(f"  -> {r.status_code}")
    body = wait_done(http, ids[7], 30)
    still = [get(http, ids[i])["status"] for i in (0, 1, n - 1)]
    say(f"session 7: {body['status']}.  Others (0, 1, {n - 1}): {still}, so {n - 1} are still waiting.")
    check(f"GET /sessions lists all {n} of them", {s["session_id"] for s in listed} >= set(ids))
    check("the worker's cpu did not grow while they waited", seconds(cpu2) - seconds(cpu1) < 0.5)
    check("answering session 7 finished it", r.status_code == 202 and body["status"] == "finished")
    check("the others are still waiting", still == ["running"] * 3)
    say("tidy up: stop the other sessions, so the next demo is not blocked by this tenant's quota")
    for i, sid in enumerate(ids):
        if i != 7:
            http.post(f"/sessions/{sid}/stop", headers=HEADERS)
    until(lambda: not any(x["status"] == "running" for x in http.get("/sessions", headers=HEADERS).json()["sessions"]), 180)


def demo_active(http: httpx.Client, workers: WorkerProcesses, n: int) -> None:
    ws = [workers.spawn(tool_delay=1.0)]  # each tool call takes 1 s
    time.sleep(3)  # start the second one later: two executors creating the same SQLite file at once can fail ("database is locked")
    ws.append(workers.spawn(tool_delay=1.0))
    time.sleep(3)
    t0 = time.time()
    ids = [start_session(http, "researcher", show=False) for _ in range(n)]
    say(f"POST /sessions x {n} took {time.time() - t0:.1f} s. Each agent makes 3 tool calls (1 s each) on 2 executors.")
    peak = 0
    while True:
        statuses = [s["status"] for s in http.get("/sessions", headers=HEADERS).json()["sessions"]]
        running = statuses.count("running")
        peak = max(peak, running)
        say(f"{time.time() - t0:.0f} s: {running} running, {statuses.count('finished')} finished")
        if running == 0:
            break
        if time.time() - t0 > 600:
            raise SystemExit("FAIL: sessions did not finish in 10 minutes")
        time.sleep(5)
    total = time.time() - t0
    bodies = [get(http, sid) for sid in ids]
    say(f"all {n} ended after {total:.0f} s ({n / total:.1f} sessions/s)")
    for w in ws:
        _, rss, cpu = worker_usage(w.pid)
        say(f"executor pid {w.pid}: memory {int(rss) // 1024} MB, cpu time {cpu}")
    say(f"most sessions running at once: {peak} (the first ones finish while the last are still being created)")
    check("most of them were in flight together", peak >= n * 0.5)
    check("every session finished", all(b["status"] == "finished" for b in bodies))
    check("every session made its 3 tool calls, with no errors",
          all(b["counters"]["tool_calls"] == 3 and b["counters"]["tool_errors"] == 0 for b in bodies))
    check("no executor died", all(w.poll() is None for w in ws))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("demo", choices=["run", "hitl", "reject", "stop", "messages", "kill", "zombie", "hang", "waiting", "active"])
    ap.add_argument("--url", default="http://127.0.0.1:8000", help="the session manager, for run, hitl, reject, stop and messages")
    ap.add_argument("--address", default="localhost:7233", help="Temporal, for kill, zombie, hang, waiting and active")
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR, help="the executor's data, for run and hitl")
    ap.add_argument("--sessions", type=int, default=500)
    a = ap.parse_args()
    if a.demo in ("run", "hitl", "reject", "stop", "messages"):
        with httpx.Client(base_url=a.url, timeout=10) as http:
            if a.demo in ("run", "hitl"):
                demo_run(http, a.data_dir, a.demo == "hitl")
            else:
                {"reject": demo_reject, "stop": demo_stop, "messages": demo_messages}[a.demo](http)
        return report()
    data_dir = tempfile.mkdtemp()
    workers = WorkerProcesses(a.address, data_dir, quiet=True)
    manager = None
    try:
        manager, url = start_manager(a.address, workers.task_queue, f"{data_dir}/manager.log")
        say(f"session manager (HTTP API) running at {url}")
        print(f"  logs: {data_dir}/manager.log (API calls), {data_dir}/workers.log (executors)")
        with httpx.Client(base_url=url, timeout=30) as http:
            if a.demo == "waiting":
                demo_waiting(http, workers, a.sessions)
            elif a.demo == "active":
                demo_active(http, workers, a.sessions)
            else:
                {"kill": demo_kill, "zombie": demo_zombie, "hang": demo_hang}[a.demo](http, workers)
    finally:
        workers.cleanup()
        if manager:
            manager.kill()
    return report()


if __name__ == "__main__":
    sys.exit(main())
