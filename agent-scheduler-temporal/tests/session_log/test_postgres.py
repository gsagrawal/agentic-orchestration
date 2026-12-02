"""The Postgres session log against a real Postgres (see conftest.py). Needs the migrations: that is also a test of them."""
import os
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from session_log.blobs import LocalBlobStore
from session_log.config import SessionLogConfig
from session_log.crypto import Cipher, SharedKeyProvider
from session_log.models import Entry, Kind, SessionClosed, StaleAttempt
from session_log.postgres import PostgresSessionLog, PurgeFailed, SessionLogPurger

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def parts(pg_db, tmp_path):
    owner, app_dsn, retention_dsn = pg_db
    blobs = LocalBlobStore(str(tmp_path / "blobs"))
    cfg = SessionLogConfig(payload_threshold_bytes=100, default_retention_days=30, tenant_retention_days={"long": 90})
    log = PostgresSessionLog(app_dsn, Cipher(SharedKeyProvider(os.urandom(32))), blobs, cfg)
    purger = SessionLogPurger(retention_dsn, blobs, cfg)
    yield log, purger, blobs, owner
    log.close()
    purger.close()


def entry(tenant="acme", session="s1", step=0, kind=Kind.MODEL_REPLY, attempt=1, **payload):
    return Entry(tenant, session, step, kind, attempt, payload or {"x": 1})


def test_append_then_get_and_read_in_order(parts):
    log, *_ = parts
    log.append(entry(step=1, kind=Kind.TOOL_RESULT, v="r"))
    log.append(entry(step=0, kind=Kind.MODEL_REPLY, v="m"))
    log.append(entry(step=0, kind=Kind.TOOL_REQUEST, v="q"))
    assert log.get("acme", "s1", 0, Kind.TOOL_REQUEST).payload == {"v": "q"}
    assert log.get("acme", "s1", 5, Kind.MODEL_REPLY) is None
    assert [e.payload["v"] for e in log.read("acme", "s1")] == ["m", "q", "r"]
    assert [e.payload["v"] for e in log.read("acme", "s1", up_to_seq=1)] == ["m", "q"]


def test_a_retry_gets_back_the_first_write(parts):
    log, *_ = parts
    first = log.append(entry(attempt=1, v="first"))
    again = log.append(entry(attempt=2, v="second"))  # a later attempt does not overwrite
    assert first.payload == again.payload == {"v": "first"}
    assert len(log.read("acme", "s1")) == 1


def test_an_older_attempt_is_refused_once_a_newer_one_wrote(parts):
    log, *_ = parts
    log.append(entry(attempt=3, v="new"))
    with pytest.raises(StaleAttempt):
        log.append(entry(attempt=2, v="zombie"))
    assert log.get("acme", "s1", 0, Kind.MODEL_REPLY).payload == {"v": "new"}


def test_bodies_are_encrypted_in_the_database(parts):
    log, _, _, owner = parts
    log.append(entry(v="plainly-visible-text"))
    with psycopg.connect(owner) as conn:
        (payload, key_id) = conn.execute("SELECT payload, key_id FROM session_log_entries").fetchone()
    assert b"plainly-visible-text" not in bytes(payload) and key_id == "shared-1"


def test_records_are_scrubbed_but_a_model_reply_is_stored_exactly(parts):
    log, *_ = parts
    result = log.append(entry(kind=Kind.TOOL_RESULT, out="done, api_key=hunter22hunter", data={"password": "s3cret-value"}))
    assert "hunter22hunter" not in str(result.payload) and "s3cret-value" not in str(result.payload)
    assert "hunter22hunter" not in str(log.get("acme", "s1", 0, Kind.TOOL_RESULT).payload)
    request = log.append(entry(kind=Kind.TOOL_REQUEST, args={"headers": {"Authorization": "Bearer ghp_abcdefghijklmnopqrstuvwxyz"}}))
    assert "ghp_" not in str(request.payload)  # a record only: nothing is run from it
    # A model reply is acted on and replayed exactly, so it is not touched.
    reply = log.append(entry(kind=Kind.MODEL_REPLY, step=1, action={"args": {"q": "api_key=abc12345"}}))
    assert log.get("acme", "s1", 1, Kind.MODEL_REPLY).payload == reply.payload == {"action": {"args": {"q": "api_key=abc12345"}}}


def test_a_large_body_goes_to_the_object_store_and_reads_back(parts):
    log, _, blobs, owner = parts
    big = "x" * 5000
    log.append(entry(v=big))
    with psycopg.connect(owner) as conn:
        payload, ref, size = conn.execute("SELECT payload, blob_ref, payload_size FROM session_log_entries").fetchone()
    assert payload is None and ref.startswith("acme/s1/") and size > 5000
    assert big.encode() not in blobs.get(ref)  # ciphertext there too
    assert log.get("acme", "s1", 0, Kind.MODEL_REPLY).payload == {"v": big}


def test_a_losing_large_write_leaves_no_orphan_blob(parts, tmp_path):
    log, _, blobs, owner = parts
    log.append(entry(attempt=1, v="a" * 500))
    log.append(entry(attempt=2, v="b" * 500))  # loses: the first write stays
    with psycopg.connect(owner) as conn:
        refs = [r[0] for r in conn.execute("SELECT blob_ref FROM session_log_entries")]
    assert len(refs) == 1
    files = [p for p in (tmp_path / "blobs").rglob("*") if p.is_file()]
    assert [str(f.relative_to(tmp_path / "blobs")) for f in files] == refs


def test_a_tenant_sees_only_its_own_sessions(parts):
    log, *_ = parts
    log.append(entry(tenant="acme", v="acme-data"))
    assert log.get("globex", "s1", 0, Kind.MODEL_REPLY) is None  # same session id, other tenant: nothing
    assert log.read("globex", "s1") == []
    other = log.append(entry(tenant="globex", v="globex-data"))  # and its own entry is separate
    assert other.payload == {"v": "globex-data"}
    assert log.get("acme", "s1", 0, Kind.MODEL_REPLY).payload == {"v": "acme-data"}


def test_row_level_security_holds_even_without_the_applications_filter(parts, pg_db):
    log, *_ = parts
    log.append(entry(tenant="acme", v="a"))
    log.append(entry(tenant="globex", v="g"))
    _, app_dsn, _ = pg_db
    with psycopg.connect(app_dsn) as conn:
        assert conn.execute("SELECT count(*) FROM session_log_entries").fetchone()[0] == 0  # no tenant set: nothing
        conn.execute("SELECT set_config('app.tenant_id', 'acme', false)")
        assert [r[0] for r in conn.execute("SELECT tenant_id FROM session_log_entries")] == ["acme"]
        with pytest.raises(psycopg.errors.InsufficientPrivilege):  # and the rows cannot be written for another tenant
            conn.execute("INSERT INTO session_log_entries VALUES ('globex','s9',0,0,'model_reply',1,'k',''::bytea,NULL,0,now())")


def test_the_app_role_can_neither_update_nor_delete_entries(parts, pg_db):
    log, *_ = parts
    log.append(entry())
    _, app_dsn, _ = pg_db
    for sql in ("UPDATE session_log_entries SET attempt = 9", "DELETE FROM session_log_entries"):
        with psycopg.connect(app_dsn) as conn:
            conn.execute("SELECT set_config('app.tenant_id', 'acme', false)")
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute(sql)


def test_the_retention_role_can_delete_but_not_insert(parts, pg_db):
    log, *_ = parts
    log.append(entry())
    _, _, retention_dsn = pg_db
    with psycopg.connect(retention_dsn) as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute("INSERT INTO session_log_entries VALUES ('a','s',0,0,'model_reply',1,'k',''::bytea,NULL,0,now())")


def test_retention_deletes_only_sessions_ended_longer_ago_than_the_tenants_period(parts):
    log, purger, blobs, _ = parts
    for tenant, session, ended_days_ago in [("acme", "old", 31), ("acme", "recent", 29), ("long", "mid", 60), ("long", "older", 91)]:
        log.append(entry(tenant=tenant, session=session, v="y" * 500))  # a blob each
        log.close_session(tenant, session, NOW - timedelta(days=ended_days_ago))
    log.append(entry(session="open", v="still running"))  # never ended: never purged
    assert purger.purge_expired(NOW) == 2
    assert log.read("acme", "old") == [] and log.read("long", "older") == []
    assert len(log.read("acme", "recent")) == 1 and len(log.read("long", "mid")) == 1 and len(log.read("acme", "open")) == 1
    assert blobs.delete_prefix("acme/old/") == 0 and blobs.delete_prefix("long/older/") == 0  # blobs gone too
    assert purger.purge_expired(NOW) == 0


def test_an_ended_session_refuses_new_entries_and_leaves_no_orphan_blob(parts, tmp_path):
    log, _, _, _ = parts
    log.append(entry(session="done"))
    log.close_session("acme", "done", NOW)
    with pytest.raises(SessionClosed):
        log.append(entry(session="done", step=1, v="z" * 500))  # even a large one: its blob must not be left behind
    assert [p for p in (tmp_path / "blobs").rglob("*") if p.is_file()] == []


def test_two_writers_with_the_same_attempt_number_cannot_damage_each_others_blob(parts):
    log, *_ = parts
    first = log.append(entry(attempt=1, v="a" * 500))
    second = log.append(entry(attempt=1, v="b" * 500))  # same attempt number: the first write still wins
    assert first.payload == second.payload == {"v": "a" * 500}
    assert log.get("acme", "s1", 0, Kind.MODEL_REPLY).payload == {"v": "a" * 500}  # and its blob is intact


def test_a_session_that_never_ended_is_purged_after_retention_plus_the_grace_period(parts, pg_db):
    log, purger, blobs, owner = parts
    log.append(entry(session="killed", v="k" * 500))
    def age(days):  # started and last wrote this many days before NOW (30 retention + 14 grace = 44)
        with psycopg.connect(owner) as conn:
            conn.execute("UPDATE session_log_sessions SET started_at = %s", (NOW - timedelta(days=days),))
            conn.execute("UPDATE session_log_entries SET created_at = %s", (NOW - timedelta(days=days),))

    age(43)
    assert purger.purge_expired(NOW) == 0
    age(45)
    assert purger.purge_expired(NOW) == 1
    assert log.read("acme", "killed") == [] and blobs.delete_prefix("acme/killed/") == 0
    with pytest.raises(SessionClosed):  # a straggler cannot bring the purged session back to life
        log.append(entry(session="killed", step=9, v="late"))
    assert purger.purge_expired(NOW + timedelta(days=31)) == 1  # the kept row is removed a retention period later
    assert purger.purge_expired(NOW + timedelta(days=31)) == 0


def test_closing_a_session_twice_keeps_the_first_end(parts):
    log, purger, *_ = parts
    log.append(entry(session="s2"))
    log.close_session("acme", "s2", NOW - timedelta(days=40))
    log.close_session("acme", "s2", NOW)  # an activity retry must not restart the clock
    assert purger.purge_expired(NOW) == 1


def test_bad_ids_are_refused_before_any_sql(parts):
    log, *_ = parts
    with pytest.raises(ValueError):
        log.read("acme", "a/b")
    with pytest.raises(ValueError):
        log.get("", "s1", 0, Kind.MODEL_REPLY)


def test_a_row_moved_to_another_session_does_not_decrypt(parts, pg_db):
    log, _, _, owner = parts
    log.append(entry(session="a", v="from session a"))
    log.append(entry(session="b", v="from session b"))
    with psycopg.connect(owner) as conn:  # someone with database access swaps the bodies
        (pa,) = conn.execute("SELECT payload FROM session_log_entries WHERE session_id = 'a'").fetchone()
        conn.execute("UPDATE session_log_entries SET payload = %s WHERE session_id = 'b'", (pa,))
    with pytest.raises(ValueError):
        log.get("acme", "b", 0, Kind.MODEL_REPLY)


def test_a_running_session_is_not_purged_just_because_it_is_old(parts, pg_db):
    log, purger, _, owner = parts
    log.append(entry(session="longrun", v="old"))
    with psycopg.connect(owner) as conn:  # started 100 days ago, but wrote again 5 days ago
        conn.execute("UPDATE session_log_sessions SET started_at = %s", (NOW - timedelta(days=100),))
        conn.execute("UPDATE session_log_entries SET created_at = %s", (NOW - timedelta(days=5),))
    assert purger.purge_expired(NOW) == 0
    assert len(log.read("acme", "longrun")) == 1


def test_a_purge_that_fails_part_way_is_finished_by_the_next_run(parts):
    log, purger, blobs, _ = parts
    log.append(entry(session="p1", v="z" * 500))
    log.close_session("acme", "p1", NOW - timedelta(days=40))
    real = blobs.delete_prefix

    def failing(prefix):
        raise OSError("the object store is down")

    blobs.delete_prefix = failing
    with pytest.raises(PurgeFailed):
        purger.purge_expired(NOW)
    assert log.read("acme", "p1") == []  # the entries are gone, nothing points at a deleted blob
    blobs.delete_prefix = real
    assert purger.purge_expired(NOW) == 1  # the session row was kept, so the next run finishes the job
    assert real("acme/p1/") == 0 and purger.purge_expired(NOW) == 0


def test_one_tenants_purge_failure_does_not_stop_the_others(parts):
    log, purger, blobs, _ = parts
    for tenant in ("bad", "good"):
        log.append(entry(tenant=tenant, session="s", v="q" * 500))
        log.close_session(tenant, "s", NOW - timedelta(days=40))
    real = blobs.delete_prefix
    blobs.delete_prefix = lambda prefix: (_ for _ in ()).throw(OSError("down")) if prefix.startswith("bad/") else real(prefix)
    with pytest.raises(PurgeFailed) as e:  # reported, so a scheduled job fails loudly...
        purger.purge_expired(NOW)
    assert "bad" in str(e.value) and "purged 1 sessions" in str(e.value)
    assert log.read("good", "s") == []  # ...but the healthy tenant was purged
    blobs.delete_prefix = real
    assert purger.purge_expired(NOW) == 1  # and the failed one is finished next time


def test_the_kinds_the_context_needs_are_stored_and_the_replayed_ones_are_not_scrubbed(parts):
    log, *_ = parts
    said = log.append(entry(kind=Kind.INPUT, step=2, messages=[{"content": "the password is hunter22hunter"}]))
    answer = log.append(entry(kind=Kind.HUMAN_REPLY, step=3, content="use api_key=abc12345"))
    assert log.get("acme", "s1", 2, Kind.INPUT).payload == said.payload and "hunter22hunter" in str(said.payload)
    assert log.get("acme", "s1", 3, Kind.HUMAN_REPLY).payload == answer.payload == {"content": "use api_key=abc12345"}


def test_a_human_reply_and_a_tool_result_share_a_place_so_a_step_has_only_one(parts):
    log, *_ = parts
    log.append(entry(kind=Kind.HUMAN_REPLY, step=1, content="yes"))
    assert log.get("acme", "s1", 1, Kind.TOOL_RESULT) is None  # same place, but not the same kind: not handed back as a tool result
    assert log.append(entry(kind=Kind.TOOL_RESULT, step=1, status="ok")).kind is Kind.HUMAN_REPLY  # the first one written stays


def test_the_migration_that_adds_the_kinds_can_be_undone_only_while_none_of_them_are_stored(pg_admin_dsn, pg_roles):
    from alembic import command
    from alembic.config import Config

    from tests import pg
    from tests.session_log.conftest import ALEMBIC_INI

    with pg.migrated_database(pg_admin_dsn, ALEMBIC_INI) as (_, owner):
        cfg = Config(str(ALEMBIC_INI))
        cfg.set_main_option("sqlalchemy.url", owner)
        with psycopg.connect(owner, autocommit=True) as conn:
            conn.execute("INSERT INTO session_log_entries (tenant_id, session_id, seq, step, kind, attempt, key_id, payload, payload_size)"
                         " VALUES ('acme', 's1', 3, 0, 'input', 1, 'k', '\\x00', 1)")
            with pytest.raises(Exception):
                command.downgrade(cfg, "0001")  # an input row cannot be turned into an old kind: refused, not quietly lost
            conn.execute("DELETE FROM session_log_entries")
        command.downgrade(cfg, "0001")
        command.upgrade(cfg, "head")
