"""The writer as the real process `python -m audit_writer.main`: it ingests, keeps up with new events, and stops on SIGTERM."""
import os
import signal
import subprocess
import sys
import time

import psycopg
import pytest

from audit.models import make_event
from fakes.audit_publisher import FileAuditPublisher
from tests.pg import ROOT


def event(n):
    return make_event(event_id=f"s1:{n}:executor.authorize", ts=f"2026-01-01T10:00:{n:02d}+00:00", tenant="acme", user="u1",
                      agent_id="a", agent_version=1, session_id="s1", step=n, log_point="executor.authorize", tool="lookup",
                      decision="allowed")


def clean_environment(**extra) -> dict:
    """The runner's environment without any audit setting of its own: an AUDIT_KAFKA_BOOTSTRAP or AUDIT_WRITER_DSN exported by a developer would
    otherwise change which source the subprocess picks (setting both a file and Kafka is refused) or start a writer that should not start."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("AUDIT_")}
    return {**env, "PYTHONPATH": str(ROOT), **extra}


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
    env = clean_environment(AUDIT_FAKE_FILE=path, AUDIT_WRITER_DSN=writer_dsn)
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
    out = subprocess.run([sys.executable, "-m", "audit_writer.main"], cwd=ROOT, env=clean_environment(AUDIT_FAKE_FILE=path),
                         capture_output=True, text=True, timeout=30)
    assert out.returncode != 0 and "AUDIT_WRITER_DSN" in out.stderr  # no database configured: it says so and exits


def test_the_writer_chooses_its_source_from_the_environment(monkeypatch, tmp_path):
    import pytest

    from audit_writer.main import build_source
    from audit_writer.sources import FileSource

    for name in ("AUDIT_FAKE_FILE", "AUDIT_KAFKA_BOOTSTRAP"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(RuntimeError, match="no audit source"):
        build_source()
    monkeypatch.setenv("AUDIT_FAKE_FILE", str(tmp_path / "a.jsonl"))
    assert isinstance(build_source(), FileSource)
    monkeypatch.setenv("AUDIT_KAFKA_BOOTSTRAP", "127.0.0.1:1")
    with pytest.raises(RuntimeError, match="choose one"):
        build_source()
    monkeypatch.delenv("AUDIT_FAKE_FILE")
    source = build_source()  # the client is built without the broker being up
    try:
        assert source.source_id == "kafka:audit-events"
    finally:
        source.close()

def test_the_writer_process_exits_non_zero_when_its_source_needs_a_person(audit_db, tmp_path):
    owner, writer_dsn, _ = audit_db
    path = str(tmp_path / "audit.jsonl")
    FileAuditPublisher(path).publish(event(0))
    env = clean_environment(AUDIT_FAKE_FILE=path, AUDIT_WRITER_DSN=writer_dsn)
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


def test_the_verify_command_works_for_the_least_privileged_reader_with_no_head_check(audit_db, tmp_path):
    from audit_writer.store import PostgresAuditStore

    owner, writer_dsn, reader_dsn = audit_db
    store = PostgresAuditStore(writer_dsn)
    store.write_batch("s", [event(0), event(1)], "1", [])
    store.close()
    run = lambda *extra, dsn=reader_dsn: subprocess.run(
        [sys.executable, "-m", "audit_writer.verify", "--tenant", "acme", *extra], cwd=ROOT, capture_output=True, text=True,
        env=clean_environment(AUDIT_VERIFY_DSN=dsn))
    ok = run("--no-head-check")
    assert ok.returncode == 0 and "intact" in ok.stdout
    assert run().returncode != 0  # without the flag the reader cannot read the heads: it says so instead of claiming success
    with psycopg.connect(owner) as conn:
        conn.execute("UPDATE audit_events SET reason = 'edited'")
    assert run("--no-head-check").returncode == 1  # and a tampered chain is reported with a non-zero exit


def test_the_lag_is_reported_again_when_the_writer_goes_idle(caplog):
    import logging

    from audit_writer.sources import Batch
    from audit_writer.writer import AuditWriter

    class Source:
        source_id = "s"
        remaining = 1

        def read(self, position, max_events):
            return Batch()  # nothing to read: idle

        def lag(self, committed_position):
            return self.remaining

        def close(self):
            pass

    class Store:
        dead_lettered = 0

        def position(self, source_id):
            return None

    source = Source()
    writer = AuditWriter(source, Store())
    with caplog.at_level(logging.INFO, logger="audit_writer"):
        writer.run_once()
        assert "lag: 1 event" in caplog.text
        source.remaining = 0
        writer._last_lag_log = 0  # the throttle interval has passed
        writer.run_once()
    assert "lag: 0 event" in caplog.text  # reported on an empty read too, so it does not stay at 1


def test_the_lag_logged_while_batches_fail_is_measured_from_the_stored_position(caplog):
    import logging

    from audit_writer.sources import Batch
    from audit_writer.writer import AuditWriter

    asked = []

    class Source:
        source_id = "s"

        def read(self, position, max_events):
            return Batch(next_position="ahead")  # the read moves on, the write will fail

        def lag(self, committed_position):
            asked.append(committed_position)
            return 7

        def close(self):
            pass

    class Store:
        dead_lettered = 0

        def position(self, source_id):
            return "stored"

        def write_batch(self, *a, **k):
            raise RuntimeError("the database is down")

    writer = AuditWriter(Source(), Store())
    with caplog.at_level(logging.INFO, logger="audit_writer"):
        with pytest.raises(RuntimeError):
            writer.run_once()
        writer._log_lag()  # what run_forever does after a failed batch
    assert asked == ["stored"] and "lag: 7 event(s)" in caplog.text  # from what the database holds, not from how far the source read
