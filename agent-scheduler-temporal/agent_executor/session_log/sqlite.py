"""FAKED session log in a SQLite file (same interface as PostgresSessionLog, no database), for worker processes that must share
one: the in-memory fake lives in a single process. The same rules: one entry per (tenant, session, seq), first writer wins, a
stale attempt is refused, an ended session refuses writes, a tenant sees only its own sessions. No encryption, no object store.
A laptop and the tests, not production."""
import asyncio
import json
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime

from agent_executor.session_log.models import PAYLOAD_MODELS, REPLAYED_AS_IS, Entry, Kind, SessionClosed, StaleAttempt, check_id, seq_for
from shared.scrub import scrub

SCHEMA = """
CREATE TABLE IF NOT EXISTS entries (
    tenant TEXT NOT NULL, session_id TEXT NOT NULL, seq INTEGER NOT NULL, step INTEGER NOT NULL, kind TEXT NOT NULL,
    attempt INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (tenant, session_id, seq));
CREATE TABLE IF NOT EXISTS ended (tenant TEXT NOT NULL, session_id TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY (tenant, session_id));
"""
WAL_SWITCH_WAIT_S = 10.0
COLUMNS = "tenant, session_id, step, kind, attempt, payload"


@contextmanager
def txn(path: str):
    """One connection per call; BEGIN IMMEDIATE takes the write lock up front, so two processes cannot both pass a check and then
    both write. (The executor shares no code with the other services, so this is its own copy of the tool service's helper.)"""
    conn = sqlite3.connect(path, timeout=30, isolation_level=None)
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def _entry(row) -> Entry:
    tenant, session_id, step, kind, attempt, payload = row
    return Entry(tenant, session_id, step, Kind(kind), attempt, PAYLOAD_MODELS[Kind(kind)].model_validate(json.loads(payload)))


class SqliteSessionLog:
    def __init__(self, path: str):
        self._path = path
        conn = sqlite3.connect(path, timeout=30)
        self._switch_to_wal(conn)
        conn.executescript(SCHEMA)
        conn.close()

    @staticmethod
    def _switch_to_wal(conn: sqlite3.Connection) -> None:
        """Workers that start together on a fresh data directory all try this switch, and SQLite does not apply the busy timeout to
        it: the loser fails at once with "database is locked". Retried for a bounded time (the winner is done in milliseconds)."""
        give_up_at = time.monotonic() + WAL_SWITCH_WAIT_S
        while True:
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                return
            except sqlite3.OperationalError:
                if time.monotonic() > give_up_at:
                    raise
                time.sleep(0.05)

    async def append(self, entry: Entry) -> Entry:
        return await asyncio.to_thread(self._append, entry)  # blocking I/O: off the event loop

    def _append(self, entry: Entry) -> Entry:
        dumped = entry.payload.model_dump(mode="json")
        stored = dumped if entry.kind in REPLAYED_AS_IS else scrub(dumped)
        with txn(self._path) as c:
            if c.execute("SELECT 1 FROM ended WHERE tenant = ? AND session_id = ?", (entry.tenant, entry.session_id)).fetchone():
                raise SessionClosed(entry.session_id)
            row = c.execute(f"SELECT {COLUMNS} FROM entries WHERE tenant = ? AND session_id = ? AND seq = ?",
                            (entry.tenant, entry.session_id, entry.seq)).fetchone()
            if row is None:
                c.execute("INSERT INTO entries VALUES (?, ?, ?, ?, ?, ?, ?)",
                          (entry.tenant, entry.session_id, entry.seq, entry.step, entry.kind.value, entry.attempt, json.dumps(stored)))
                return Entry(entry.tenant, entry.session_id, entry.step, entry.kind, entry.attempt, PAYLOAD_MODELS[entry.kind].model_validate(stored))
        existing = _entry(row)
        if existing.attempt > entry.attempt:
            raise StaleAttempt(f"{entry.session_id} seq {entry.seq} was written by attempt {existing.attempt}")
        return existing

    async def get(self, tenant: str, session_id: str, step: int, kind: Kind) -> Entry | None:
        check_id("tenant", tenant)
        found = await asyncio.to_thread(self._read, "tenant = ? AND session_id = ? AND seq = ?", (tenant, session_id, seq_for(step, kind)))
        return found[0] if found and found[0].kind is kind else None

    async def read(self, tenant: str, session_id: str, up_to_seq: int | None = None) -> list[Entry]:
        check_id("tenant", tenant)
        return await asyncio.to_thread(self._read, "tenant = ? AND session_id = ? AND seq <= ?",
                                       (tenant, session_id, up_to_seq if up_to_seq is not None else 2**31 - 1))

    def _read(self, where: str, params: tuple) -> list[Entry]:
        with txn(self._path) as c:
            return [_entry(r) for r in c.execute(f"SELECT {COLUMNS} FROM entries WHERE {where} ORDER BY seq", params).fetchall()]

    def read_any_tenant(self, session_id: str) -> list[Entry]:
        """For tests: the session's entries whichever tenant it belongs to (session ids are unique in a test)."""
        return self._read("session_id = ?", (session_id,))

    async def close_session(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        check_id("tenant", tenant)
        await asyncio.to_thread(self._close, tenant, session_id, ended_at)

    def _close(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        with txn(self._path) as c:
            c.execute("INSERT OR IGNORE INTO ended VALUES (?, ?, ?)", (tenant, session_id, ended_at.isoformat()))

    async def close(self) -> None:
        pass
