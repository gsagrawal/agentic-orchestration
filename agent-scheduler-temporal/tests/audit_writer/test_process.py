"""The writer as the real process `python -m audit_writer.main`: it ingests, keeps up with new events, and stops on SIGTERM."""
import os
import signal
import subprocess
import sys
import time

import psycopg

from audit.models import make_event
from fakes.audit_publisher import FileAuditPublisher
from tests.pg import ROOT


def event(n):
    return make_event(event_id=f"s1:{n}:executor.authorize", ts=f"2026-01-01T10:00:{n:02d}+00:00", tenant="acme", user="u1",
                      agent_id="a", agent_version=1, session_id="s1", step=n, log_point="executor.authorize", tool="lookup",
                      decision="allowed")


def count(owner_dsn) -> int:
    with psycopg.connect(owner_dsn) as conn:
        return conn.execute("SELECT count(*) FROM audit_events").fetchone()[0]


def wait_for(check, timeout=20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if check():
            return True
        time.sleep(0.1)
    return False


def test_the_writer_process_ingests_follows_the_file_and_stops_cleanly(audit_db, tmp_path):
    owner, writer_dsn, _ = audit_db
    path = str(tmp_path / "audit.jsonl")
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    env = {**os.environ, "AUDIT_FAKE_FILE": path, "AUDIT_WRITER_DSN": writer_dsn, "PYTHONPATH": str(ROOT)}
    proc = subprocess.Popen([sys.executable, "-m", "audit_writer.main", "--poll-interval", "0.05"], cwd=ROOT, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        assert wait_for(lambda: count(owner) == 1), "the first event was not ingested"
        pub.publish(event(1))  # new events are picked up while it runs
        assert wait_for(lambda: count(owner) == 2)
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=10) == 0  # a clean stop
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.stdout.close()
    clean = {k: v for k, v in os.environ.items() if k != "AUDIT_WRITER_DSN"}  # a DSN in the runner's own environment would start the writer
    out = subprocess.run([sys.executable, "-m", "audit_writer.main"], cwd=ROOT, env={**clean, "AUDIT_FAKE_FILE": path, "PYTHONPATH": str(ROOT)},
                         capture_output=True, text=True, timeout=30)
    assert out.returncode != 0 and "AUDIT_WRITER_DSN" in out.stderr  # no database configured: it says so and exits


def test_the_writer_process_exits_non_zero_when_its_source_needs_a_person(audit_db, tmp_path):
    owner, writer_dsn, _ = audit_db
    path = str(tmp_path / "audit.jsonl")
    FileAuditPublisher(path).publish(event(0))
    env = {**os.environ, "AUDIT_FAKE_FILE": path, "AUDIT_WRITER_DSN": writer_dsn, "PYTHONPATH": str(ROOT)}
    proc = subprocess.Popen([sys.executable, "-m", "audit_writer.main", "--poll-interval", "0.05"], cwd=ROOT, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert wait_for(lambda: count(owner) == 1)
        open(path, "wb").close()  # truncated while it runs
        assert proc.wait(timeout=20) == 1  # it stopped, loudly, instead of staying up and storing nothing
        err = proc.stderr.read()  # once: a second read() of the same pipe returns nothing
        assert "needs a person" in err or "audit writer stopped" in err
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.stdout.close()
        proc.stderr.close()
