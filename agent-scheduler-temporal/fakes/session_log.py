"""FAKED session log, in memory (same interface as session_log.postgres.PostgresSessionLog, no database).

For tests that run in one process. It keeps what Postgres would reject or hide: one entry per (tenant, session,
seq), first writer wins, a stale attempt is refused, and a tenant sees only its own sessions."""
import dataclasses
import threading
from datetime import datetime

from session_log.models import REPLAYED_AS_IS, Entry, Kind, SessionClosed, StaleAttempt, check_id, seq_for
from shared.scrub import scrub


class InMemorySessionLog:
    def __init__(self):
        self._lock = threading.Lock()
        self._entries: dict[tuple[str, str, int], Entry] = {}
        self.ended: dict[tuple[str, str], datetime] = {}

    def append(self, entry: Entry) -> Entry:
        key = (entry.tenant, entry.session_id, entry.seq)
        if entry.kind not in REPLAYED_AS_IS:  # as the real log does: what a tool did is scrubbed, what is replayed as it is is not
            entry = dataclasses.replace(entry, payload=scrub(entry.payload))
        with self._lock:
            if (entry.tenant, entry.session_id) in self.ended:
                raise SessionClosed(entry.session_id)
            existing = self._entries.get(key)
            if existing is None:
                self._entries[key] = entry
                return entry
        if existing.attempt > entry.attempt:
            raise StaleAttempt(f"{entry.session_id} seq {entry.seq} was written by attempt {existing.attempt}")
        return existing

    def get(self, tenant: str, session_id: str, step: int, kind: Kind) -> Entry | None:
        check_id("tenant", tenant)
        with self._lock:
            found = self._entries.get((tenant, session_id, seq_for(step, kind)))
        return found if found is not None and found.kind is kind else None

    def read(self, tenant: str, session_id: str, up_to_seq: int | None = None) -> list[Entry]:
        check_id("tenant", tenant)
        with self._lock:
            rows = [e for (t, s, _), e in self._entries.items() if t == tenant and s == session_id]
        return sorted((e for e in rows if up_to_seq is None or e.seq <= up_to_seq), key=lambda e: e.seq)

    def read_any_tenant(self, session_id: str) -> list[Entry]:
        """For tests: the session's entries whichever tenant it belongs to (session ids are unique in a test)."""
        with self._lock:
            return sorted((e for e in self._entries.values() if e.session_id == session_id), key=lambda e: e.seq)

    def close_session(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        check_id("tenant", tenant)
        with self._lock:
            self.ended.setdefault((tenant, session_id), ended_at)


class SqliteSessionLog:
    """FAKED session log in a SQLite file, for worker processes that must share one (the in-memory one lives in a single
    process). Same rules as the in-memory fake; no encryption, no object store, no row-level security beyond the tenant key."""

    SCHEMA = """
    CREATE TABLE IF NOT EXISTS entries (
        tenant TEXT NOT NULL, session_id TEXT NOT NULL, seq INTEGER NOT NULL, step INTEGER NOT NULL, kind TEXT NOT NULL,
        attempt INTEGER NOT NULL, payload TEXT NOT NULL, PRIMARY KEY (tenant, session_id, seq));
    CREATE TABLE IF NOT EXISTS ended (tenant TEXT NOT NULL, session_id TEXT NOT NULL, at TEXT NOT NULL, PRIMARY KEY (tenant, session_id));
    """

    def __init__(self, path: str):
        import sqlite3

        self._path = path
        conn = sqlite3.connect(path)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(self.SCHEMA)
        conn.close()

    @staticmethod
    def _entry(row) -> Entry:
        import json

        tenant, session_id, step, kind, attempt, payload = row
        return Entry(tenant, session_id, step, Kind(kind), attempt, json.loads(payload))

    def append(self, entry: Entry) -> Entry:
        import json

        from shared.db import txn

        if entry.kind not in REPLAYED_AS_IS:
            entry = dataclasses.replace(entry, payload=scrub(entry.payload))
        with txn(self._path) as c:
            if c.execute("SELECT 1 FROM ended WHERE tenant = ? AND session_id = ?", (entry.tenant, entry.session_id)).fetchone():
                raise SessionClosed(entry.session_id)
            row = c.execute("SELECT tenant, session_id, step, kind, attempt, payload FROM entries WHERE tenant = ? AND session_id = ? AND seq = ?",
                            (entry.tenant, entry.session_id, entry.seq)).fetchone()
            if row is None:
                c.execute("INSERT INTO entries VALUES (?, ?, ?, ?, ?, ?, ?)", (entry.tenant, entry.session_id, entry.seq, entry.step,
                                                                              entry.kind.value, entry.attempt, json.dumps(entry.payload)))
                return entry
        existing = self._entry(row)
        if existing.attempt > entry.attempt:
            raise StaleAttempt(f"{entry.session_id} seq {entry.seq} was written by attempt {existing.attempt}")
        return existing

    def get(self, tenant: str, session_id: str, step: int, kind: Kind) -> Entry | None:
        check_id("tenant", tenant)
        found = next((e for e in self.read(tenant, session_id) if e.seq == seq_for(step, kind)), None)
        return found if found is not None and found.kind is kind else None

    def read(self, tenant: str, session_id: str, up_to_seq: int | None = None) -> list[Entry]:
        from shared.db import txn

        check_id("tenant", tenant)
        with txn(self._path) as c:
            rows = c.execute("SELECT tenant, session_id, step, kind, attempt, payload FROM entries WHERE tenant = ? AND session_id = ?"
                             " AND seq <= ? ORDER BY seq", (tenant, session_id, up_to_seq if up_to_seq is not None else 2**31 - 1)).fetchall()
        return [self._entry(r) for r in rows]

    def read_any_tenant(self, session_id: str) -> list[Entry]:
        """For tests: the session's entries whichever tenant it belongs to (session ids are unique in a test)."""
        from shared.db import txn

        with txn(self._path) as c:
            rows = c.execute("SELECT tenant, session_id, step, kind, attempt, payload FROM entries WHERE session_id = ? ORDER BY seq", (session_id,)).fetchall()
        return [self._entry(r) for r in rows]

    def close_session(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        from shared.db import txn

        check_id("tenant", tenant)
        with txn(self._path) as c:
            c.execute("INSERT OR IGNORE INTO ended VALUES (?, ?, ?)", (tenant, session_id, ended_at.isoformat()))
