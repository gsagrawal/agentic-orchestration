"""Reading the audit file: positions, partial lines, unreadable records."""
import os

import pytest

from audit.models import make_event
from audit_writer.sources import FileSource, SourceError, SourceFatal
from fakes.audit_publisher import FileAuditPublisher


def event(n, tenant="acme", **over):
    fields = dict(event_id=f"s1:{n}:executor.authorize", ts=f"2026-01-01T00:00:{n:02d}+00:00", tenant=tenant, user="u1",
                  agent_id="researcher", agent_version=1, session_id="s1", step=n, log_point="executor.authorize",
                  tool="lookup", decision="allowed", args={"q": "x"})
    fields.update(over)
    return make_event(**fields)


@pytest.fixture
def path(tmp_path):
    return str(tmp_path / "audit.jsonl")


def test_a_missing_file_is_just_empty(path):
    assert len(FileSource(path).read(None, 10)) == 0


def test_it_reads_in_batches_and_continues_from_the_position(path):
    pub = FileAuditPublisher(path)
    for n in range(5):
        pub.publish(event(n))
    src = FileSource(path)
    first = src.read(None, 2)
    assert [e.step for e in first.events] == [0, 1] and first.next_position is not None
    second = src.read(first.next_position, 10)
    assert [e.step for e in second.events] == [2, 3, 4]
    assert len(src.read(second.next_position, 10)) == 0 and src.read(second.next_position, 10).next_position is None
    pub.publish(event(5))  # new data after catching up
    assert [e.step for e in src.read(second.next_position, 10).events] == [5]


def test_a_line_still_being_written_is_left_for_later(path):
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    with open(path, "ab") as f:
        f.write(event(1).to_json().encode()[:20])  # no newline yet
    src = FileSource(path)
    batch = src.read(None, 10)
    assert [e.step for e in batch.events] == [0]
    with open(path, "ab") as f:
        f.write(event(1).to_json().encode()[20:] + b"\n")
    assert [e.step for e in src.read(batch.next_position, 10).events] == [1]


def test_an_unreadable_record_becomes_a_dead_letter_and_does_not_stop_the_rest(path):
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    with open(path, "ab") as f:
        f.write(b"this is not json\n")
        f.write(b'{"event_id": "x"}\n')  # JSON, but not an event
        f.write(b"\n")  # a blank line is skipped, not a dead letter
    pub.publish(event(2))
    batch = FileSource(path).read(None, 10)
    assert [e.step for e in batch.events] == [0, 2]
    assert [d.raw for d in batch.dead_letters] == ["this is not json", '{"event_id": "x"}']
    assert all(d.error and d.position.isdigit() for d in batch.dead_letters)


def test_a_file_that_shrank_is_an_error_not_a_silent_restart(path):
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    src = FileSource(path)
    position = src.read(None, 10).next_position
    open(path, "wb").close()  # truncated
    with pytest.raises(SourceFatal):  # truncated: not a transient error, a person must decide
        src.read(position, 10)
    assert issubclass(SourceFatal, SourceError)


def test_a_replaced_file_is_fatal_even_if_it_has_grown_past_the_old_position(path, tmp_path):
    pub = FileAuditPublisher(path)
    for n in range(3):
        pub.publish(event(n))
    src = FileSource(path)
    position = src.read(None, 10).next_position
    import os

    os.replace(path, str(tmp_path / "rotated.jsonl"))  # rotated away; a new, longer file takes its place
    new = FileAuditPublisher(path)
    for n in range(10):
        new.publish(event(n))
    with pytest.raises(SourceFatal, match="different file"):
        src.read(position, 10)


def test_a_position_that_is_not_the_start_of_a_line_is_fatal(path):
    FileAuditPublisher(path).publish(event(0))
    import os

    with pytest.raises(SourceFatal, match="start of a line"):
        FileSource(path).read(f"{os.stat(path).st_ino}:5", 10)


def test_a_file_that_disappears_after_being_read_is_fatal(path):
    FileAuditPublisher(path).publish(event(0))
    src = FileSource(path)
    position = src.read(None, 10).next_position
    import os

    os.remove(path)
    with pytest.raises(SourceFatal, match="gone"):
        src.read(position, 10)


def test_each_event_remembers_where_it_was_read_from(path):
    pub = FileAuditPublisher(path)
    for n in range(3):
        pub.publish(event(n))
    batch = FileSource(path).read(None, 10)
    assert [int(p) for p in batch.positions] == [0, len(event(0).to_json()) + 1, 2 * (len(event(0).to_json()) + 1)]


def test_absurdly_nested_json_is_a_dead_letter_not_a_crash(path):
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    with open(path, "ab") as f:
        f.write(b"[" * 100_000 + b"\n")
    pub.publish(event(1))
    batch = FileSource(path).read(None, 10)
    assert [e.step for e in batch.events] == [0, 1] and len(batch.dead_letters) == 1


def test_a_line_that_is_not_valid_utf8_is_a_dead_letter_not_a_quietly_changed_event(path):
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    with open(path, "ab") as f:
        f.write(event(1).to_json().encode().replace(b"u1", b"u\xff") + b"\n")  # a valid event whose user has a byte that is not UTF-8
    pub.publish(event(2))
    batch = FileSource(path).read(None, 10)
    assert [e.step for e in batch.events] == [0, 2]  # the damaged one was not repaired into "u" + U+FFFD and stored
    (letter,) = batch.dead_letters
    assert "UnicodeDecodeError" in letter.error and "\ufffd" in letter.raw  # kept for a person, shown with a replacement character


def test_the_position_and_checks_come_from_the_file_that_is_actually_open(path, monkeypatch):
    import os as _os

    pub = FileAuditPublisher(path)
    for n in range(3):
        pub.publish(event(n))
    src = FileSource(path)
    real_open = open
    inode_of_opened = []

    def spy_open(p, *a, **k):
        f = real_open(p, *a, **k)
        inode_of_opened.append(_os.fstat(f.fileno()).st_ino)
        return f

    import builtins

    monkeypatch.setattr(builtins, "open", spy_open)
    batch = src.read(None, 10)
    monkeypatch.undo()
    assert batch.next_position.split(":")[0] == str(inode_of_opened[0])  # the inode in the position is the opened file's


def test_a_record_larger_than_the_limit_is_a_dead_letter_read_in_bounded_pieces(path, monkeypatch):
    import audit_writer.sources as module

    monkeypatch.setattr(module, "MAX_RECORD_BYTES", 1000)
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    with open(path, "ab") as f:
        f.write(b"x" * 50_000 + b"\n")  # a runaway line, far over the limit
    pub.publish(event(1))
    batch = FileSource(path).read(None, 10)
    assert [e.step for e in batch.events] == [0, 1]
    (letter,) = batch.dead_letters
    assert "larger than 1000 bytes" in letter.error and len(letter.raw) <= 1001 and letter.position.isdigit()


def test_a_huge_record_still_being_written_is_left_alone_and_not_stored_in_memory(path, monkeypatch):
    import audit_writer.sources as module

    monkeypatch.setattr(module, "MAX_RECORD_BYTES", 1000)
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    with open(path, "ab") as f:
        f.write(b"y" * 50_000)  # no newline yet
    src = FileSource(path)
    first = src.read(None, 10)
    assert [e.step for e in first.events] == [0] and first.dead_letters == []  # the unfinished record is not consumed
    with open(path, "ab") as f:
        f.write(b"\n")
    second = src.read(first.next_position, 10)
    assert len(second.dead_letters) == 1 and "larger than" in second.dead_letters[0].error  # and once it is complete, it is set aside


def test_error_text_and_raw_text_of_a_bad_record_are_capped(path):
    pub = FileAuditPublisher(path)
    with open(path, "ab") as f:
        f.write(b'{"event_id": "' + b"a" * 100_000 + b'"}\n')
    (letter,) = FileSource(path).read(None, 10).dead_letters
    assert len(letter.raw) <= 10_000 and len(letter.error) <= 10_000


def test_a_file_truncated_in_place_and_grown_back_is_noticed_by_the_checksum(path):
    pub = FileAuditPublisher(path)
    for n in range(3):
        pub.publish(event(n))
    src = FileSource(path)
    position = src.read(None, 10).next_position
    assert position.count(":") == 2  # inode:offset:checksum
    old = open(path, "rb").read()
    with open(path, "r+b") as f:  # the same file (same inode), emptied, then rewritten: the same line lengths, so a newline sits at the old
        f.truncate(0)  # boundary, but different content before it, and then it has grown past the offset
    with open(path, "ab") as f:
        f.write(old.replace(b'"user":"u1"', b'"user":"u2"') + event(3).to_json().encode() + b"\n")
    assert os.path.getsize(path) > len(old) and open(path, "rb").read()[len(old) - 1:len(old)] == b"\n"  # a bare offset check would pass
    with pytest.raises(SourceFatal, match="not the ones that were read"):
        src.read(position, 10)


def test_an_older_position_without_a_checksum_is_still_understood(path):
    FileAuditPublisher(path).publish(event(0))
    src = FileSource(path)
    ino, offset, _ = src.read(None, 10).next_position.split(":")
    assert len(src.read(f"{ino}:{offset}", 10).events) == 0  # at the end already, and accepted without the checksum


def test_a_rewrite_of_the_consumed_part_is_noticed_even_when_the_end_of_it_is_unchanged(path):
    pub = FileAuditPublisher(path)
    for n in range(2):  # records A and B are consumed
        pub.publish(event(n))
    src = FileSource(path)
    position = src.read(None, 10).next_position
    old = open(path, "rb").read()
    first_line, rest = old.split(b"\n", 1)
    changed_first = first_line.replace(b'"user":"u1"', b'"user":"u2"')  # A is replaced by an equal-length C; B is left exactly as it was
    assert len(changed_first) == len(first_line)
    with open(path, "r+b") as f:
        f.truncate(0)
    with open(path, "ab") as f:
        f.write(changed_first + b"\n" + rest + event(2).to_json().encode() + b"\n")  # then a new record D
    with pytest.raises(SourceFatal, match="not the ones that were read"):  # a checksum of only the last bytes would have passed this
        src.read(position, 10)


def test_normal_appends_keep_the_checksum_valid(path):
    pub = FileAuditPublisher(path)
    src = FileSource(path)
    position, seen = None, []
    for n in range(5):
        pub.publish(event(n))
        batch = src.read(position, 10)
        seen += [e.step for e in batch.events]
        position = batch.next_position or position
    assert seen == [0, 1, 2, 3, 4]


def test_the_position_describes_the_bytes_that_were_parsed_even_if_the_file_changes_during_the_read(path, monkeypatch):
    import builtins

    pub = FileAuditPublisher(path)
    for n in range(2):
        pub.publish(event(n))
    original = open(path, "rb").read()
    real_open = builtins.open
    state = {"reads": 0}

    class Meddling:
        """Wraps the file the source opens, and rewrites the first record on disk right after the source has parsed it."""

        def __init__(self, f):
            self._f = f

        def __getattr__(self, name):
            return getattr(self._f, name)

        def __enter__(self):
            self._f.__enter__()
            return self

        def __exit__(self, *exc):
            return self._f.__exit__(*exc)

        def readline(self, *a):
            line = self._f.readline(*a)
            state["reads"] += 1
            if state["reads"] == 1:  # the first record has been read: now the file is changed under the reader (an in-place recovery)
                with real_open(path, "r+b") as w:
                    w.write(original.split(b"\n", 1)[0].replace(b'"user":"u1"', b'"user":"u2"'))
            return line

    monkeypatch.setattr(builtins, "open", lambda p, *a, **k: Meddling(real_open(p, *a, **k)) if str(p) == path and a and "b" in a[0] else real_open(p, *a, **k))
    first = FileSource(path).read(None, 10)
    monkeypatch.undo()
    assert [e.step for e in first.events] == [0, 1] and first.events[0].user == "u1"  # parsed from the original bytes
    with pytest.raises(SourceFatal, match="not the ones that were read"):  # the checksum is of those bytes, so the changed file is caught next time
        FileSource(path).read(first.next_position, 10)


def test_a_reader_waits_while_the_publisher_holds_the_write_lock(path):
    """The publisher takes back a failed write before it releases its lock, so a reader that respects the lock never sees such an event."""
    import fcntl
    FileAuditPublisher(path).publish(event(0))
    fd = os.open(path, os.O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)  # a write in progress
        busy = FileSource(path).read(None, 10)
        assert len(busy) == 0 and busy.next_position is None
    finally:
        os.close(fd)  # the lock is released
    assert [e.step for e in FileSource(path).read(None, 10).events] == [0]
