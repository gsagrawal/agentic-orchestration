"""The audit event and the file fake."""
import json
import multiprocessing
import os

import pytest

from audit.models import DECISION_ALLOWED, AuditEvent, make_event
from audit.publisher import AuditUnavailable
from fakes.audit_publisher import FailingAudit, FileAuditPublisher


def event(n=0, **over):
    fields = dict(event_id=f"s1:{n}:executor.authorize", ts="2026-01-01T00:00:00+00:00", tenant="acme", user="u1",
                  agent_id="researcher", agent_version=1, session_id="s1", step=n, log_point="executor.authorize",
                  tool="lookup", decision=DECISION_ALLOWED, args={"q": "x"})
    fields.update(over)
    return make_event(**fields)


def test_an_event_round_trips_through_json_and_has_an_ordering_key():
    e = event(3)
    assert AuditEvent.from_json(e.to_json()) == e
    assert e.key == "acme/s1"


def test_args_are_scrubbed_before_they_are_part_of_the_event():
    e = event(args={"cmd": "curl -H 'Authorization: Bearer abcdefgh12345678' x", "api_key": "hunter22hunter"})
    assert "abcdefgh12345678" not in e.to_json() and "hunter22hunter" not in e.to_json()


@pytest.mark.parametrize("over", [{"tenant": ""}, {"session_id": "a b"}, {"event_id": ""}, {"decision": "maybe"}])
def test_a_malformed_event_is_refused(over):
    with pytest.raises(ValueError):
        event(**over)


def test_a_model_supplied_tool_name_is_kept_as_text_and_cut_to_length():
    e = event(tool="rm -rf /; " + "x" * 1000, decision="denied")
    assert len(e.tool) == 300


def test_the_file_fake_appends_one_json_line_per_event_in_order(tmp_path):
    pub = FileAuditPublisher(str(tmp_path / "sub" / "audit.jsonl"))  # the folder is created
    for n in range(3):
        pub.publish(event(n))
    lines = open(pub.path).read().splitlines()
    assert [json.loads(l)["step"] for l in lines] == [0, 1, 2]
    assert pub.read_all() == [event(n) for n in range(3)]


def test_an_unwritable_file_raises_audit_unavailable(tmp_path):
    pub = FileAuditPublisher(str(tmp_path / "audit.jsonl"))
    (tmp_path / "audit.jsonl").mkdir()  # a directory where the file should be
    with pytest.raises(AuditUnavailable):
        pub.publish(event())


def test_failing_audit_fails_the_first_n_then_passes_through(tmp_path):
    inner = FileAuditPublisher(str(tmp_path / "a.jsonl"))
    pub = FailingAudit(inner, failures=2)
    for _ in range(2):
        with pytest.raises(AuditUnavailable):
            pub.publish(event())
    pub.publish(event())
    assert len(inner.read_all()) == 1 and pub.attempts == 3
    with pytest.raises(AuditUnavailable):
        FailingAudit(inner).publish(event())  # failures=None: always down


def _write_many(path, worker):
    pub = FileAuditPublisher(path)
    for n in range(50):
        pub.publish(event(n, event_id=f"w{worker}:{n}:executor.authorize", session_id=f"w{worker}"))


def test_several_processes_can_share_one_file_without_interleaving_lines(tmp_path):
    path = str(tmp_path / "shared.jsonl")
    ctx = multiprocessing.get_context("spawn")  # not fork: the test process has threads
    procs = [ctx.Process(target=_write_many, args=(path, w)) for w in range(4)]
    [p.start() for p in procs]
    [p.join() for p in procs]
    events = FileAuditPublisher(path).read_all()  # every line parses: none was torn
    assert len(events) == 200 and len({e.event_id for e in events}) == 200


def test_a_long_but_valid_session_id_still_makes_a_valid_event():
    sid = "s" * 190
    e = event(session_id=sid, event_id=f"{sid}:0:executor.authorize")  # the id is longer than a plain id may be
    assert AuditEvent.from_json(e.to_json()) == e


def test_huge_arguments_are_cut_to_a_preview_so_a_broker_would_still_take_the_event():
    from audit.models import MAX_ARGS_BYTES

    e = event(args={"script": "x" * 1_000_000, "api_key": "hunter22hunter"})
    assert len(e.to_json()) < MAX_ARGS_BYTES and e.args["_truncated"] is True and e.args["_original_bytes"] > 1_000_000
    assert "hunter22hunter" not in e.to_json()
    assert event(args={"q": "short"}).args == {"q": "short"}  # small ones are untouched


def test_a_torn_line_from_an_earlier_failed_write_does_not_swallow_the_next_event(tmp_path):
    pub = FileAuditPublisher(str(tmp_path / "audit.jsonl"))
    pub.publish(event(0))
    with open(pub.path, "ab") as f:
        f.write(event(1).to_json().encode()[:30])  # the disk filled up half way through a line
    pub.publish(event(2))
    lines = open(pub.path).read().splitlines()
    assert len(lines) == 3 and AuditEvent.from_json(lines[2]) == event(2)  # the new event stands on its own line
    with pytest.raises(ValueError):
        AuditEvent.from_json(lines[1])  # the fragment is still just a bad line (a reader keeps it as a dead letter)


def test_a_failed_write_is_taken_back(tmp_path, monkeypatch):
    pub = FileAuditPublisher(str(tmp_path / "audit.jsonl"))
    pub.publish(event(0))
    size = (tmp_path / "audit.jsonl").stat().st_size
    import fakes.audit_publisher as module

    real_write = module.os.write

    def short_write(fd, data):  # the disk takes part of the line: the first bytes really are written, then the call falls short
        return real_write(fd, data[:-5])

    monkeypatch.setattr(module.os, "write", short_write)
    with pytest.raises(AuditUnavailable):
        pub.publish(event(1))
    assert (tmp_path / "audit.jsonl").stat().st_size == size  # the partial bytes were taken back: only a rollback can make this true


def test_read_all_skips_a_torn_line_instead_of_failing(tmp_path):
    pub = FileAuditPublisher(str(tmp_path / "a.jsonl"))
    pub.publish(event(0))
    with open(pub.path, "ab") as f:
        f.write(b'{"event_id": "torn')
    pub.publish(event(1))
    assert [e.step for e in pub.read_all()] == [0, 1]


def test_an_oversized_user_or_agent_id_is_cut_not_trusted():
    e = event(user="u" * 5000, agent_id="a" * 5000)
    assert len(e.user) == 200 and len(e.agent_id) == 200


def test_a_secret_in_a_model_supplied_tool_name_or_reason_is_scrubbed_and_odd_arguments_are_wrapped():
    e = event(tool="curl -H 'Authorization: Bearer ghp_abcdefghijklmnopqrstuvwxyz'", decision="denied", reason="no api_key=hunter22hunter")
    assert "ghp_" not in e.to_json() and "hunter22hunter" not in e.to_json()
    assert event(args="rm -rf /").args == {"value": "rm -rf /"} and event(args=[1, 2]).args == {"value": [1, 2]} and event(args=None).args == {}


def test_text_no_store_could_keep_is_cleaned_where_the_event_is_made():
    e = event(args={"cmd": "a\x00b", "k\x00": ["x\ud800y"]}, tool="t\x00", reason="r\ud800")
    assert "\x00" not in e.to_json() and e.args["cmd"] == "a\ufffdb" and e.args["k\ufffd"] == ["x?y"]
    assert e.tool == "t\ufffd" and e.reason == "r?"
    e.to_json().encode("utf-8")  # valid text throughout


def test_a_new_audit_file_also_has_its_directory_synced(tmp_path, monkeypatch):
    import fakes.audit_publisher as module

    synced = []
    real_fsync = module.os.fsync
    monkeypatch.setattr(module.os, "fsync", lambda fd: (synced.append(module.os.fstat(fd).st_mode), real_fsync(fd))[1])
    pub = FileAuditPublisher(str(tmp_path / "audit.jsonl"))
    pub.publish(event(0))  # creates the file: the file and its directory
    import stat

    assert [stat.S_ISREG(m) for m in synced] == [True, False]  # a regular file, then a directory
    synced.clear()
    pub.publish(event(1))  # the file exists now: only the file
    assert [stat.S_ISREG(m) for m in synced] == [True]


def test_a_stalled_lock_holder_makes_publish_give_up_instead_of_waiting_for_ever(tmp_path):
    import fcntl
    import time

    path = str(tmp_path / "audit.jsonl")
    pub = FileAuditPublisher(path, lock_timeout_s=0.3)
    pub.publish(event(0))
    holder = os.open(path, os.O_RDWR)  # another live process holds the file lock and has stopped
    fcntl.flock(holder, fcntl.LOCK_EX)
    try:
        start = time.monotonic()
        with pytest.raises(AuditUnavailable, match="timed out"):
            pub.publish(event(1))
        assert 0.25 < time.monotonic() - start < 3
    finally:
        os.close(holder)
    pub.publish(event(2))  # once it lets go, publishing works again, and the thread lock was not left held
    assert [e.step for e in pub.read_all()] == [0, 2]


def test_a_thread_that_holds_the_publish_lock_too_long_makes_another_give_up(tmp_path):
    import threading

    pub = FileAuditPublisher(str(tmp_path / "audit.jsonl"), lock_timeout_s=0.2)
    pub._lock.acquire()  # stands in for a thread stuck inside publish
    result = []
    t = threading.Thread(target=lambda: result.append(_try(pub)))
    t.start()
    t.join(3)
    pub._lock.release()
    assert result == ["gave up"]


def _try(pub):
    try:
        pub.publish(event(0))
    except AuditUnavailable:
        return "gave up"
