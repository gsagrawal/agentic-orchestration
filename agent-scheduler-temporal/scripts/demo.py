"""Demo client: makes real HTTP calls to the running session manager, then checks the outcome.

    python3 -m scripts.demo            # an agent that runs to the end by itself
    python3 -m scripts.demo --hitl     # an agent that stops to ask a human, then continues after a reply

The three servers must be running (`make demo` and `make demo-hitl` start them and leave them running; `make servers-stop` stops them).
Exit code is 0 if every check passed.
"""
import argparse
import sys
import time

import httpx

from agent_executor.main import DEFAULT_DATA_DIR
from tool_service.service import ToolService

HEADERS = {"X-Tenant": "demo-tenant", "X-User": "demo-user"}


def wait_for_status(http: httpx.Client, session_id: str, want: set[str], timeout_s: float = 60) -> dict:
    end = time.time() + timeout_s
    while time.time() < end:
        body = http.get(f"/sessions/{session_id}", headers=HEADERS).json()
        if body["status"] in want:
            return body
        time.sleep(0.5)
    raise SystemExit(f"FAIL: session {session_id} did not reach {want} in {timeout_s}s (last: {body})")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8000")
    ap.add_argument("--hitl", action="store_true", help="use the agent that asks a human")
    ap.add_argument("--data-dir", default=DEFAULT_DATA_DIR)
    args = ap.parse_args()

    agent = "asker" if args.hitl else "researcher"
    checks: list[tuple[str, bool]] = []
    with httpx.Client(base_url=args.url, timeout=10) as http:
        r = http.post("/sessions", headers=HEADERS, json={"agent_id": agent, "message": "Check the weather and report."})
        print(f"POST /sessions  agent={agent} -> {r.status_code} {r.json()}")
        checks.append(("session started (201)", r.status_code == 201))
        session_id = r.json()["session_id"]

        if args.hitl:
            # The asker's first step is a question for a human (step 0). The session stays "running" while it waits.
            time.sleep(2)
            body = http.get(f"/sessions/{session_id}", headers=HEADERS).json()
            print(f"GET  status while waiting -> {body['status']} tool_calls={body['counters']['tool_calls']}")
            checks.append(("still running, waiting for the human", body["status"] == "running"))
            checks.append(("no tool ran before the reply", body["counters"]["tool_calls"] == 0))

            wrong = http.post(f"/sessions/{session_id}/replies", headers={**HEADERS, "X-User": "someone-else"}, json={"step": 0, "text": "yes"})
            print(f"POST reply from another user -> {wrong.status_code}")
            checks.append(("another user's reply refused (403)", wrong.status_code == 403))

            r = http.post(f"/sessions/{session_id}/replies", headers=HEADERS, json={"step": 0, "text": "yes, proceed"})
            print(f"POST reply step=0 -> {r.status_code} {r.json()}")
            checks.append(("reply accepted (202)", r.status_code == 202))

        body = wait_for_status(http, session_id, {"finished", "failed", "stopped", "step_cap", "expired", "rejected", "timed_out"})
        print(f"GET  final -> {body}")
        checks.append(("session finished", body["status"] == "finished"))
        checks.append(("no tool errors", body["counters"]["tool_errors"] == 0 and body["counters"]["tool_outcome_unknown"] == 0))
        expected = 1 if args.hitl else 3
        checks.append((f"{expected} tool call(s) ran", body["counters"]["tool_calls"] == expected))

    # The effects ledger is the executor's fake tool service; no tool effect may have happened twice.
    ledger = ToolService(f"{args.data_dir}/tools.db").ledger
    mine = {k: n for k, n in ledger.counts().items() if k.startswith(f"{session_id}:")}
    print("effects per step:", mine)
    checks.append(("every effect happened exactly once", bool(mine) and all(n == 1 for n in mine.values())))
    checks.append(("no duplicate effects in the ledger", not ledger.duplicates()))

    print()
    for name, ok in checks:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    ok = all(ok for _, ok in checks)
    print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
