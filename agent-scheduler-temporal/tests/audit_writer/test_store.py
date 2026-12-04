"""The audit store and the writer against a real Postgres (see conftest.py)."""
import dataclasses
import threading
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from audit.models import make_event
from audit_writer.sources import DeadLetter, FileSource
from audit_writer.store import PostgresAuditStore, ensure_partitions
from audit_writer.writer import AuditWriter
from fakes.audit_publisher import FileAuditPublisher

SRC = "test-source"


def event(n, tenant="acme", agent="researcher", day=1, **over):
    fields = dict(event_id=f"{tenant}-s:{n}:executor.authorize", ts=f"2026-01-{day:02d}T10:00:{n % 60:02d}+00:00", tenant=tenant,
                  user="u1", agent_id=agent, agent_version=1, session_id=f"{tenant}-s", step=n, log_point="executor.authorize",
                  tool="lookup", decision="allowed", args={"q": "x"})
    fields.update(over)
    return make_event(**fields)


@pytest.fixture
def store(audit_db):
    owner, writer, reader = audit_db
    s = PostgresAuditStore(writer)
    yield s
    s.close()


def rows(owner, sql="SELECT event_id FROM audit_events ORDER BY ts, event_id"):
    with psycopg.connect(owner) as conn:
        return [r[0] for r in conn.execute(sql)]


def test_a_batch_is_stored_and_the_position_moves_with_it(audit_db, store):
    assert store.write_batch(SRC, [event(0), event(1)], "100", []) == 2
    assert rows(audit_db[0]) == ["acme-s:0:executor.authorize", "acme-s:1:executor.authorize"]
    assert store.position(SRC) == "100" and store.position("other") is None


def test_a_replayed_batch_changes_nothing(audit_db, store):
    store.write_batch(SRC, [event(0), event(1)], "100", [])
    assert store.write_batch(SRC, [event(0), event(1), event(2)], "150", []) == 1  # only the new one
    assert store.write_batch(SRC, [event(2), event(2)], "150", []) == 0  # a duplicate inside one batch too
    assert len(rows(audit_db[0])) == 3
    assert store.verify_chain("acme") == []  # and the chain has no gaps or doubles


def test_the_chain_links_each_event_to_the_one_before_in_its_tenant(audit_db, store):
    store.write_batch(SRC, [event(0), event(0, tenant="globex"), event(1), event(1, tenant="globex")], "9", [])
    owner = audit_db[0]
    assert rows(owner, "SELECT chain_seq FROM audit_events WHERE tenant_id = 'acme' ORDER BY chain_seq") == [1, 2]
    assert rows(owner, "SELECT chain_seq FROM audit_events WHERE tenant_id = 'globex' ORDER BY chain_seq") == [1, 2]
    assert store.verify_chain("acme") == [] and store.verify_chain("globex") == []
    assert store.verify_chain("nobody") == []  # nothing stored, nothing wrong


def test_editing_a_stored_row_is_detected(audit_db, store):
    store.write_batch(SRC, [event(n) for n in range(4)], "9", [])
    owner = audit_db[0]
    with psycopg.connect(owner) as conn:  # someone with full access rewrites history
        conn.execute("UPDATE audit_events SET decision = 'denied' WHERE event_id = 'acme-s:1:executor.authorize'")
    problems = store.verify_chain("acme")
    assert any("columns differ" in p for p in problems)
    with psycopg.connect(owner) as conn:
        conn.execute("UPDATE audit_events SET decision = 'allowed'")  # put the column back...
        conn.execute("UPDATE audit_events SET body = replace(body, 'lookup', 'run_code') WHERE event_id = 'acme-s:2:executor.authorize'")
    problems = store.verify_chain("acme")  # ...but the body no longer matches its hash
    assert any("hash does not match" in p for p in problems)


def test_removing_a_stored_row_is_detected(audit_db, store):
    store.write_batch(SRC, [event(n) for n in range(4)], "9", [])
    with psycopg.connect(audit_db[0]) as conn:
        conn.execute("DELETE FROM audit_events WHERE event_id = 'acme-s:1:executor.authorize'")
    assert any("sequence" in p for p in store.verify_chain("acme"))
    with psycopg.connect(audit_db[0]) as conn:
        conn.execute("DELETE FROM audit_events WHERE event_id = 'acme-s:3:executor.authorize'")  # the last one: the head gives it away
    assert any("head" in p for p in store.verify_chain("acme"))


def test_a_database_failure_part_way_stores_nothing_and_does_not_move_the_position(audit_db, store):
    store.write_batch(SRC, [event(0)], "10", [])
    real = store._store_events

    def then_the_connection_drops(conn, good, careful):
        real(conn, good, careful)  # the rows are written inside the transaction...
        raise psycopg.OperationalError("connection lost")  # ...and then the database fails: everything must roll back

    store._store_events = then_the_connection_drops
    with pytest.raises(psycopg.OperationalError):
        store.write_batch(SRC, [event(2), event(3)], "99", [DeadLetter("5", "raw", "err")])
    assert rows(audit_db[0]) == ["acme-s:0:executor.authorize"]
    assert store.position(SRC) == "10" and rows(audit_db[0], "SELECT count(*) FROM audit_dead_letters") == [0]
    store._store_events = real
    assert store.write_batch(SRC, [event(2), event(3)], "99", [DeadLetter("5", "raw", "err")]) == 2  # the retry stores them
    assert store.verify_chain("acme") == []


def test_an_event_the_database_refuses_is_set_aside_by_itself_and_the_rest_of_the_batch_is_stored(audit_db, store):
    broken = event(1)
    object.__setattr__(broken, "decision", "maybe")  # passes every check made beforehand; the table's own CHECK refuses it
    assert store.write_batch(SRC, [event(0), broken, event(2)], "50", [], positions=["0", "10", "20"]) == 2
    assert rows(audit_db[0]) == ["acme-s:0:executor.authorize", "acme-s:2:executor.authorize"]
    (letter,) = rows(audit_db[0], "SELECT position || '|' || error FROM audit_dead_letters")
    assert letter.startswith("10|") and "CheckViolation" in letter
    assert store.position(SRC) == "50" and store.dead_lettered == 1 and store.verify_chain("acme") == []  # the chain skipped it cleanly


@pytest.mark.parametrize("over", [{"args": {"x": float("nan")}}, {"agent_version": 3_000_000_000}, {"step": -1}, {"user": 5}])
def test_values_postgres_would_refuse_are_set_aside_beforehand(audit_db, store, over):
    bad = dataclasses.replace(event(1), **over)
    assert store.write_batch(SRC, [event(0), bad, event(2)], "9", []) == 2 and store.dead_lettered == 1
    assert store.verify_chain("acme") == []


def test_a_time_at_the_edge_of_the_range_is_a_dead_letter_not_a_crash(audit_db, store):
    assert store.write_batch(SRC, [event(0), event(1, ts="0001-01-01T00:00:00+05:00")], "9", []) == 1
    assert "outside the range" in rows(audit_db[0], "SELECT error FROM audit_dead_letters")[0]


def test_unreadable_bytes_in_a_dead_letter_do_not_stop_the_writer(audit_db, store):
    store.write_batch(SRC, [], "9", [DeadLetter("1", "a\x00b\ud800", "NUL in \x00 there")])
    assert rows(audit_db[0], "SELECT raw FROM audit_dead_letters") == ["a\ufffdb?"]


def test_two_tenants_with_the_same_event_id_are_both_kept(audit_db, store):
    a, b = event(0, tenant="acme"), event(0, tenant="globex")
    object.__setattr__(b, "event_id", a.event_id)  # the same id, in another tenant
    assert store.write_batch(SRC, [a, b], "9", []) == 2
    assert store.verify_chain("acme") == [] and store.verify_chain("globex") == []


def test_the_migration_cuts_partitions_at_utc_midnight_whatever_the_servers_time_zone(pg_admin_dsn, audit_roles):
    from tests import pg
    from tests.audit_writer.conftest import ALEMBIC_INI

    with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
        conn.execute("ALTER ROLE postgres SET timezone = 'Asia/Kolkata'")
    try:
        with pg.migrated_database(pg_admin_dsn, ALEMBIC_INI) as (name, owner):
            created = ensure_partitions(owner, datetime.now(timezone.utc), 5)  # all of these days exist already: no overlap error
            assert created == []
            with psycopg.connect(owner) as conn:
                conn.execute("SET timezone = 'UTC'")  # show the bounds in UTC whatever the server's own zone
                (bound,) = conn.execute("SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class c WHERE c.relname = %s",
                                        (f"audit_events_{datetime.now(timezone.utc):%Y%m%d}",)).fetchone()
            assert bound.startswith("FOR VALUES FROM ('") and "00:00:00+00'" in bound  # UTC midnight, not a local one
    finally:
        with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
            conn.execute("ALTER ROLE postgres RESET timezone")


def test_unreadable_records_and_unusable_times_are_kept_as_dead_letters(audit_db, store):
    naive = event(1, ts="2026-01-01T10:00:01")  # no time zone
    assert store.write_batch(SRC, [event(0), naive], "7", [DeadLetter("3", "garbage", "JSONDecodeError")]) == 1
    letters = rows(audit_db[0], "SELECT error FROM audit_dead_letters ORDER BY id")
    assert len(letters) == 2 and "no time zone" in letters[1]
    assert rows(audit_db[0]) == ["acme-s:0:executor.authorize"]


def test_the_writer_role_can_add_but_not_change_or_remove_events(audit_db, store):
    store.write_batch(SRC, [event(0)], "1", [])
    _, writer_dsn, _ = audit_db
    for sql in ("UPDATE audit_events SET reason = 'x'", "DELETE FROM audit_events", "TRUNCATE audit_events"):
        with psycopg.connect(writer_dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(sql)


def test_a_reader_sees_only_its_own_tenant_and_nothing_without_one(audit_db, store):
    store.write_batch(SRC, [event(0), event(0, tenant="globex")], "1", [])
    _, _, reader_dsn = audit_db
    reader = PostgresAuditStore(reader_dsn)
    try:
        assert [e.tenant for e in reader.query("acme")] == ["acme"]
        assert [e.tenant for e in reader.query("globex")] == ["globex"]
        with psycopg.connect(reader_dsn) as conn:  # no tenant set: no rows
            assert conn.execute("SELECT count(*) FROM audit_events").fetchone()[0] == 0
            conn.execute("SELECT set_config('app.tenant_id', 'acme', false)")
            assert conn.execute("SELECT count(DISTINCT tenant_id) FROM audit_events").fetchone()[0] == 1
        with psycopg.connect(reader_dsn) as conn, pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("INSERT INTO audit_events SELECT * FROM audit_events")
        assert reader.verify_chain("acme", check_head=False) == []  # a reader can check the chain (not the head)
    finally:
        reader.close()


def test_what_did_agent_x_do_last_tuesday(audit_db, store):
    store.write_batch(SRC, [event(0, agent="a", day=5), event(1, agent="a", day=6), event(2, agent="b", day=6), event(3, agent="a", day=7)], "1", [])
    got = store.query("acme", agent_id="a", since=datetime(2026, 1, 6, tzinfo=timezone.utc), until=datetime(2026, 1, 7, tzinfo=timezone.utc))
    assert [e.step for e in got] == [1]
    assert [e.step for e in store.query("acme")] == [0, 1, 2, 3]


def test_concurrent_writers_keep_one_unbroken_chain(audit_db, store):
    _, writer_dsn, _ = audit_db
    other = PostgresAuditStore(writer_dsn)
    errors = []

    def go(s, base, source):
        try:
            for i in range(10):
                s.write_batch(source, [event(base + i * 3 + k) for k in range(3)], str(i), [])
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=go, args=(store, 0, "a")), threading.Thread(target=go, args=(other, 1000, "b"))]
    [t.start() for t in threads]
    [t.join() for t in threads]
    other.close()
    assert errors == [] and len(rows(audit_db[0])) == 60
    assert store.verify_chain("acme") == []


def test_daily_partitions_are_created_and_events_land_in_them(audit_db, store):
    owner = audit_db[0]
    start = datetime(2026, 2, 1, tzinfo=timezone.utc)
    assert ensure_partitions(owner, start, 3) == ["audit_events_20260201", "audit_events_20260202", "audit_events_20260203"]
    assert ensure_partitions(owner, start, 3) == []  # idempotent
    store.write_batch(SRC, [event(0, day=1), make_event(**{**event(1).__dict__, "ts": "2026-02-02T08:00:00+00:00", "event_id": "late"})], "1", [])
    where = rows(owner, "SELECT tableoid::regclass::text FROM audit_events ORDER BY ts")
    assert where == ["audit_events_default", "audit_events_20260202"]  # a day with no partition still works


def test_the_writer_moves_events_from_the_file_to_the_database_and_resumes_after_a_restart(audit_db, tmp_path):
    owner, writer_dsn, _ = audit_db
    path = str(tmp_path / "audit.jsonl")
    pub = FileAuditPublisher(path)
    for n in range(5):
        pub.publish(event(n))
    pub.publish(event(2))  # at-least-once: the stream repeats one
    with open(path, "ab") as f:
        f.write(b"garbage\n")
    store = PostgresAuditStore(writer_dsn)
    writer = AuditWriter(FileSource(path), store, batch_size=3)
    while writer.run_once():
        pass
    assert (writer.stored, writer.dead) == (5, 1) and len(rows(owner)) == 5

    pub.publish(event(5))
    store.close()
    store = PostgresAuditStore(writer_dsn)  # a restarted writer continues from the stored position
    restarted = AuditWriter(FileSource(path), store, batch_size=3)
    assert restarted.run_once() == 1 and restarted.run_once() == 0
    assert len(rows(owner)) == 6 and rows(owner, "SELECT count(*) FROM audit_dead_letters") == [1]
    assert store.verify_chain("acme") == []
    store.close()


def test_run_forever_survives_a_database_outage_and_stops_on_request(audit_db, tmp_path):
    _, writer_dsn, _ = audit_db
    path = str(tmp_path / "audit.jsonl")
    FileAuditPublisher(path).publish(event(0))

    class Flaky(PostgresAuditStore):
        failures = 2

        def write_batch(self, *a, **k):
            if self.failures:
                self.failures -= 1
                raise psycopg.OperationalError("the database is down")
            return super().write_batch(*a, **k)

    store = Flaky(writer_dsn)
    writer = AuditWriter(FileSource(path), store, poll_interval_s=0.01, max_backoff_s=0.05)
    stop = threading.Event()
    t = threading.Thread(target=writer.run_forever, args=(stop,))
    t.start()
    for _ in range(200):
        if writer.stored:
            break
        stop.wait(0.05)
    stop.set()
    t.join(5)
    store.close()
    assert writer.stored == 1 and not t.is_alive()


def test_an_event_the_database_could_never_take_is_set_aside_with_its_own_position_and_the_batch_goes_on(audit_db, store):
    # make_event now cleans these out, so build the events as a buggy or hostile producer could: straight from the dataclass.
    nul = dataclasses.replace(event(1), args={"cmd": "a\x00b"})  # Postgres refuses a NUL in text and jsonb
    surrogate = dataclasses.replace(event(2), tool="x\ud800y")  # and a lone surrogate
    assert store.write_batch(SRC, [event(0), nul, surrogate, event(3)], "99", [], positions=["0", "10", "20", "30"]) == 2
    assert rows(audit_db[0]) == ["acme-s:0:executor.authorize", "acme-s:3:executor.authorize"]
    letters = rows(audit_db[0], "SELECT position || '|' || error FROM audit_dead_letters ORDER BY id")
    assert [l.split("|")[0] for l in letters] == ["10", "20"] and "NUL" in letters[0] and "not valid text" in letters[1]
    assert store.position(SRC) == "99" and store.dead_lettered == 2 and store.verify_chain("acme") == []


def test_the_writer_counts_events_it_had_to_set_aside(audit_db, tmp_path):
    from audit_writer.sources import FileSource

    path = str(tmp_path / "audit.jsonl")
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    pub.publish(dataclasses.replace(event(1), args={"cmd": "a\x00b"}))  # a producer that did not clean it
    store = PostgresAuditStore(audit_db[1])
    writer = AuditWriter(FileSource(path), store)
    while writer.run_once():
        pass
    store.close()
    assert (writer.stored, writer.dead) == (1, 1)


def test_a_fresh_install_has_partitions_for_today_so_events_do_not_land_in_the_default_one(audit_db, store):
    now = datetime.now(timezone.utc)
    store.write_batch(SRC, [event(0, ts=now.isoformat())], "1", [])
    assert rows(audit_db[0], "SELECT tableoid::regclass::text FROM audit_events") == [f"audit_events_{now:%Y%m%d}"]


def test_a_day_that_already_has_rows_in_the_default_partition_can_still_be_given_a_partition(audit_db, store):
    owner = audit_db[0]
    store.write_batch(SRC, [event(0, ts="2030-03-01T10:00:00+00:00"), event(1, ts="2030-03-01T11:00:00+00:00"),
                            event(2, ts="2030-03-02T09:00:00+00:00")], "1", [])  # no partitions for these days yet
    assert set(rows(owner, "SELECT tableoid::regclass::text FROM audit_events")) == {"audit_events_default"}
    created = ensure_partitions(owner, datetime(2030, 3, 1, tzinfo=timezone.utc), 2)  # used to fail: the default partition has rows
    assert created == ["audit_events_20300301", "audit_events_20300302"]
    where = rows(owner, "SELECT event_id || ' ' || tableoid::regclass::text FROM audit_events ORDER BY ts")
    assert where == ["acme-s:0:executor.authorize audit_events_20300301", "acme-s:1:executor.authorize audit_events_20300301",
                     "acme-s:2:executor.authorize audit_events_20300302"]
    assert store.write_batch(SRC, [event(3, ts="2030-03-01T12:00:00+00:00")], "2", []) == 1  # the writer carries on
    assert store.verify_chain("acme") == []  # and nothing was lost or doubled by the move


def test_a_damaged_body_is_reported_as_a_finding_not_a_crash(audit_db, store):
    store.write_batch(SRC, [event(n) for n in range(3)], "9", [])
    with psycopg.connect(audit_db[0]) as conn:
        conn.execute("UPDATE audit_events SET body = '{not json' WHERE event_id = 'acme-s:1:executor.authorize'")
    problems = store.verify_chain("acme")
    assert any("not a valid event" in p for p in problems) and any("hash does not match" in p for p in problems)


def test_a_writer_whose_source_needs_a_person_stops_instead_of_retrying_for_ever(audit_db, tmp_path):
    from audit_writer.sources import FileSource, SourceFatal

    path = str(tmp_path / "audit.jsonl")
    FileAuditPublisher(path).publish(event(0))
    store = PostgresAuditStore(audit_db[1])
    writer = AuditWriter(FileSource(path), store, poll_interval_s=0.01)
    writer.run_once()
    open(path, "wb").close()  # truncated
    with pytest.raises(SourceFatal):
        writer.run_forever(threading.Event())
    store.close()


def test_a_field_too_long_for_an_index_entry_is_set_aside_beforehand(audit_db, store):
    import os as _os

    huge = dataclasses.replace(event(1), agent_id=_os.urandom(3000).hex())  # 6000 characters that do not compress
    assert store.write_batch(SRC, [event(0), huge, event(2)], "9", [], positions=["0", "10", "20"]) == 2
    (letter,) = rows(audit_db[0], "SELECT position || '|' || error FROM audit_dead_letters")
    assert letter.startswith("10|") and "too long to index" in letter
    assert store.verify_chain("acme") == []


def test_an_index_size_refusal_the_checks_missed_is_still_recovered_event_by_event(audit_db, store, monkeypatch):
    import audit_writer.store as module

    real = store._store_events

    def refuse_one(conn, good, careful):
        if not careful:
            raise psycopg.errors.ProgramLimitExceeded("index row size exceeds the maximum")  # SQLSTATE 54000, an OperationalError to psycopg
        return real(conn, good, careful)

    monkeypatch.setattr(store, "_store_events", refuse_one)
    assert store.write_batch(SRC, [event(0), event(1)], "9", []) == 2  # the first attempt failed, the careful one stored both
    assert issubclass(psycopg.errors.ProgramLimitExceeded, psycopg.OperationalError) and module.REFUSED_BY_THE_DATA


def test_a_body_whose_time_is_not_a_time_is_reported_not_a_crash(audit_db, store):
    store.write_batch(SRC, [event(n) for n in range(3)], "9", [])
    with psycopg.connect(audit_db[0]) as conn:
        conn.execute("UPDATE audit_events SET body = replace(body, '2026-01-01T10:00:01+00:00', 'invalid') WHERE event_id = 'acme-s:1:executor.authorize'")
    problems = store.verify_chain("acme")  # returns its findings instead of raising
    assert any("not a valid event" in p for p in problems) and any("hash does not match" in p for p in problems)


def test_a_body_nested_beyond_the_recursion_limit_is_reported_not_a_crash(audit_db, store):
    store.write_batch(SRC, [event(n) for n in range(3)], "9", [])
    with psycopg.connect(audit_db[0]) as conn:
        conn.execute("UPDATE audit_events SET body = repeat('[', 100000) WHERE event_id = 'acme-s:1:executor.authorize'")
    problems = store.verify_chain("acme")  # the findings come back, including the hash mismatch
    assert any("not a valid event" in p for p in problems) and any("hash does not match" in p for p in problems)


def test_a_stale_writer_cannot_overwrite_a_newer_checkpoint(audit_db, store):
    from audit_writer.store import PositionConflict

    assert store.write_batch(SRC, [event(0)], "10", [], expected_position=None) == 1  # the first batch: nothing was stored when it was read
    assert store.position(SRC) == "10"
    # Two writers read from "10". The first stores its batch and moves the position on.
    assert store.write_batch(SRC, [event(1)], "20", [], expected_position="10") == 1
    # The second, slower one still believes the position is "10": its batch and its checkpoint are refused, and nothing of it is stored.
    with pytest.raises(PositionConflict):
        store.write_batch(SRC, [event(2), event(3)], "15", [], expected_position="10")
    assert store.position(SRC) == "20"  # the newer checkpoint stands
    assert rows(audit_db[0]) == ["acme-s:0:executor.authorize", "acme-s:1:executor.authorize"]  # the stale batch was rolled back, events too
    assert store.verify_chain("acme") == []


def test_two_writers_that_both_believe_nothing_is_stored_cannot_both_store(audit_db, store):
    from audit_writer.store import PositionConflict

    assert store.write_batch(SRC, [event(0)], "10", [], expected_position=None) == 1
    with pytest.raises(PositionConflict):
        store.write_batch(SRC, [event(1)], "10", [], expected_position=None)  # it also started from "nothing", but something is there now


def test_the_writer_stops_when_another_writer_has_moved_the_position(audit_db, tmp_path):
    from audit_writer.sources import FileSource
    from audit_writer.store import PositionConflict

    path = str(tmp_path / "audit.jsonl")
    pub = FileAuditPublisher(path)
    pub.publish(event(0))
    store = PostgresAuditStore(audit_db[1])
    writer = AuditWriter(FileSource(path), store)
    real_read = writer._source.read

    def read_then_another_writer_stores(position, max_events):
        batch = real_read(position, max_events)
        store.write_batch(writer._source.source_id, [], "somewhere-else", [])  # the other writer moves the position meanwhile
        return batch

    writer._source.read = read_then_another_writer_stores
    with pytest.raises(PositionConflict):  # run_forever does not retry this for ever: it stops, loudly
        writer.run_forever(threading.Event())
    assert rows(audit_db[0]) == []  # and the batch it had read was not stored
    store.close()
