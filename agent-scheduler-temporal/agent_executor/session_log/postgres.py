"""The session log on Postgres (psycopg 3, an async connection pool), with large bodies in the object store.

Two database roles, so the writer cannot delete and the deleter cannot write:
  - session_log_app (PostgresSessionLog): INSERT and SELECT on entries, tenant-isolated by row-level security.
  - session_log_retention (SessionLogPurger): SELECT and DELETE, nothing else.
Every transaction of the app role first sets `app.tenant_id`; a policy lets it see only that tenant's rows, so a
bug in the shared loop code that asks for another tenant's session finds nothing instead of someone's data.
"""
import json
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

from psycopg_pool import AsyncConnectionPool

from agent_executor.session_log.blobs import BlobStore
from agent_executor.session_log.config import SessionLogConfig
from agent_executor.session_log.crypto import Cipher
from agent_executor.session_log.models import PAYLOAD_MODELS, REPLAYED_AS_IS, Entry, Kind, SessionClosed, StaleAttempt, check_id, seq_for
from shared.scrub import scrub

INSERT_ENTRY = """
INSERT INTO session_log_entries (tenant_id, session_id, seq, step, kind, attempt, key_id, payload, blob_ref, payload_size)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (tenant_id, session_id, seq) DO NOTHING
"""
SELECT_COLUMNS = "step, kind, attempt, key_id, payload, blob_ref"


def blob_prefix(tenant: str, session_id: str) -> str:
    return f"{tenant}/{session_id}/"


class PostgresSessionLog:
    def __init__(self, pool: AsyncConnectionPool, cipher: Cipher, blobs: BlobStore, config: SessionLogConfig):
        self._pool = pool
        self._cipher = cipher
        self._blobs = blobs
        self._threshold = config.payload_threshold_bytes

    @classmethod
    async def open(cls, dsn: str, cipher: Cipher, blobs: BlobStore, config: SessionLogConfig, max_connections: int = 10) -> "PostgresSessionLog":
        pool = AsyncConnectionPool(dsn, min_size=1, max_size=max_connections, open=False)
        await pool.open()
        return cls(pool, cipher, blobs, config)

    async def close(self) -> None:
        await self._pool.close()

    async def append(self, entry: Entry) -> Entry:
        # What a tool did is scrubbed, and that scrubbed copy is what the model is shown from then on. A model reply, a message
        # from the user and a human's answer are replayed as they are, so they are stored as they are.
        dumped = entry.payload.model_dump(mode="json")
        stored_payload = dumped if entry.kind in REPLAYED_AS_IS else scrub(dumped)
        plaintext = json.dumps(stored_payload, separators=(",", ":"), sort_keys=True).encode()
        key_id, ciphertext = self._cipher.encrypt(entry.tenant, plaintext, f"{entry.session_id}/{entry.seq}")
        blob_ref = None
        if len(plaintext) > self._threshold:
            # Unique per write: a concurrent writer with the same attempt number must never share (or delete) our blob.
            blob_ref = f"{blob_prefix(entry.tenant, entry.session_id)}{entry.seq}-{entry.attempt}-{uuid.uuid4().hex[:12]}"
            await self._blobs.put(blob_ref, ciphertext)
        written = False
        try:
            async with self._tenant_tx(entry.tenant) as conn:
                await self._check_open(conn, entry)
                cur = await conn.execute(INSERT_ENTRY, (
                    entry.tenant, entry.session_id, entry.seq, entry.step, entry.kind.value, entry.attempt, key_id,
                    None if blob_ref else ciphertext, blob_ref, len(plaintext),
                ))
                inserted = cur.rowcount == 1
                existing = None if inserted else await self._select(conn, entry.tenant, entry.session_id, entry.seq)
            written = inserted  # only once the transaction has committed
        finally:
            if blob_ref and not written:
                await self._blobs.delete(blob_ref)  # lost the race, or failed: no row points at this blob
        if written:
            return Entry(entry.tenant, entry.session_id, entry.step, entry.kind, entry.attempt, PAYLOAD_MODELS[entry.kind].model_validate(stored_payload))
        if existing is None:  # cannot happen unless the row was deleted between the two statements
            raise RuntimeError("the entry vanished while being written")
        if existing.attempt > entry.attempt:
            raise StaleAttempt(f"{entry.session_id} seq {entry.seq} was written by attempt {existing.attempt}")
        return existing

    async def get(self, tenant: str, session_id: str, step: int, kind: Kind) -> Entry | None:
        check_id("session_id", session_id)
        async with self._tenant_tx(tenant) as conn:
            found = await self._select(conn, tenant, session_id, seq_for(step, kind))
        return found if found is not None and found.kind is kind else None  # a human reply shares its slot with a tool result

    async def read(self, tenant: str, session_id: str, up_to_seq: int | None = None) -> list[Entry]:
        check_id("session_id", session_id)
        async with self._tenant_tx(tenant) as conn:
            cur = await conn.execute(
                f"SELECT {SELECT_COLUMNS} FROM session_log_entries WHERE tenant_id = %s AND session_id = %s"
                " AND seq <= %s ORDER BY seq",
                (tenant, session_id, up_to_seq if up_to_seq is not None else 2**31 - 1),
            )
            rows = await cur.fetchall()
        return [await self._entry(tenant, session_id, row) for row in rows]

    async def close_session(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        check_id("session_id", session_id)
        async with self._tenant_tx(tenant) as conn:
            # The first end wins: a repeated call (an activity retry) must not restart the retention clock.
            await conn.execute(
                "INSERT INTO session_log_sessions (tenant_id, session_id, ended_at) VALUES (%s, %s, %s)"
                " ON CONFLICT (tenant_id, session_id) DO UPDATE SET ended_at = EXCLUDED.ended_at"
                " WHERE session_log_sessions.ended_at IS NULL",
                (tenant, session_id, ended_at),
            )

    @asynccontextmanager
    async def _tenant_tx(self, tenant: str):
        check_id("tenant", tenant)
        async with self._pool.connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))  # true: this transaction only
            yield conn

    @staticmethod
    async def _check_open(conn, entry: Entry) -> None:
        """Registers the session on its first write and refuses a write once it has ended. (This is also what stops a
        late write from a replaced worker landing in data that the purge job is about to delete.)"""
        await conn.execute("INSERT INTO session_log_sessions (tenant_id, session_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                           (entry.tenant, entry.session_id))
        # FOR SHARE: waits for a close_session that is running, so a write cannot slip in just after the session ended.
        cur = await conn.execute("SELECT ended_at FROM session_log_sessions WHERE tenant_id = %s AND session_id = %s FOR SHARE",
                                 (entry.tenant, entry.session_id))
        (ended_at,) = await cur.fetchone()
        if ended_at is not None:
            raise SessionClosed(f"{entry.session_id} ended at {ended_at}")

    async def _select(self, conn, tenant: str, session_id: str, seq: int) -> Entry | None:
        cur = await conn.execute(
            f"SELECT {SELECT_COLUMNS} FROM session_log_entries WHERE tenant_id = %s AND session_id = %s AND seq = %s",
            (tenant, session_id, seq),
        )
        row = await cur.fetchone()
        return await self._entry(tenant, session_id, row) if row else None

    async def _entry(self, tenant: str, session_id: str, row) -> Entry:
        step, kind, attempt, key_id, payload, blob_ref = row
        body = bytes(payload) if payload is not None else await self._blobs.get(blob_ref)
        plaintext = self._cipher.decrypt(tenant, key_id, body, f"{session_id}/{seq_for(step, Kind(kind))}")
        return Entry(tenant, session_id, step, Kind(kind), attempt, PAYLOAD_MODELS[Kind(kind)].model_validate(json.loads(plaintext)))


class PurgeFailed(Exception):
    """The purge ran for every tenant it could; this lists the ones that failed. They are retried on the next run."""


class SessionLogPurger:
    """Deletes the sessions whose retention has run out. Runs as its own role, on a schedule, not in the executor."""

    def __init__(self, pool: AsyncConnectionPool, blobs: BlobStore, config: SessionLogConfig, batch: int = 500):
        self._pool = pool
        self._blobs = blobs
        self._config = config
        self._batch = batch

    @classmethod
    async def open(cls, dsn: str, blobs: BlobStore, config: SessionLogConfig, batch: int = 500) -> "SessionLogPurger":
        pool = AsyncConnectionPool(dsn, min_size=1, max_size=2, open=False)
        await pool.open()
        return cls(pool, blobs, config, batch)

    async def close(self) -> None:
        await self._pool.close()

    async def purge_expired(self, now: datetime) -> int:
        """Returns how many sessions were deleted. Each tenant's own retention applies. A session that ended is
        deleted once its tenant's retention has passed; one that never ended (its workflow was killed) once the
        retention plus the grace period have passed since it started and nothing has been written for the grace period."""
        async with self._pool.connection() as conn:
            cur = await conn.execute("SELECT DISTINCT tenant_id FROM session_log_sessions")
            tenants = [r[0] for r in await cur.fetchall()]
        purged, failures = 0, []
        for tenant in tenants:
            try:
                purged += await self._purge_tenant(tenant, now)
            except Exception as e:  # one tenant's failure (say, its blob store) must not stop the others' purge
                failures.append(f"{tenant}: {e!r}")
        if failures:
            raise PurgeFailed(f"purged {purged} sessions; failed for {'; '.join(failures)}")
        return purged

    async def _purge_tenant(self, tenant: str, now: datetime) -> int:
        retention = timedelta(days=self._config.retention_days(tenant))
        ended_before = now - retention
        started_before = now - retention - timedelta(days=self._config.unclosed_grace_days)
        quiet_since = now - timedelta(days=self._config.unclosed_grace_days)  # silent this long: not running any more
        await self._finish_pending_cleanups(tenant)  # blobs a failed earlier run left behind, retried first
        purged = 0
        while True:  # sessions that ended: delete everything, the session row too
            sessions = await self._candidates(
                "SELECT session_id FROM session_log_sessions WHERE tenant_id = %s AND ended_at IS NOT NULL AND ended_at < %s LIMIT %s",
                (tenant, ended_before, self._batch))
            if not sessions:
                break
            await self._delete_ended(tenant, sessions)
            purged += len(sessions)
        skipped: list[str] = []  # selected as quiet but written to since: left alone, and not selected again in this run
        while True:  # sessions that never ended: delete the data but keep the row, marked ended (see _delete_quiet)
            sessions = await self._candidates(
                "SELECT s.session_id FROM session_log_sessions s WHERE s.tenant_id = %s AND s.ended_at IS NULL AND s.started_at < %s"
                " AND s.session_id <> ALL(%s::text[])"
                # a session that never closed but is still writing is alive, however old it is
                " AND NOT EXISTS (SELECT 1 FROM session_log_entries e WHERE e.tenant_id = s.tenant_id"
                "  AND e.session_id = s.session_id AND e.created_at >= %s) LIMIT %s",
                (tenant, started_before, skipped, quiet_since, self._batch))
            if not sessions:
                break
            done = await self._delete_quiet(tenant, sessions, now, quiet_since)
            skipped += [sid for sid in sessions if sid not in done]
            purged += len(done)
        return purged

    async def _candidates(self, sql: str, params: tuple) -> list[str]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(sql, params)
            return [r[0] for r in await cur.fetchall()]

    async def _delete_ended(self, tenant: str, sessions: list[str]) -> None:
        """Sessions that ended refuse new writes already. Entries, then blobs, then the session rows: the session row is what the purge
        looks for, so if a step fails the next run finds the session again and finishes. Nothing is orphaned, and no entry is left
        pointing at a deleted blob."""
        async with self._pool.connection() as conn, conn.transaction():
            await conn.execute("DELETE FROM session_log_entries WHERE tenant_id = %s AND session_id = ANY(%s)", (tenant, sessions))
        for session_id in sessions:
            await self._blobs.delete_prefix(blob_prefix(tenant, session_id))
        async with self._pool.connection() as conn, conn.transaction():
            await conn.execute("DELETE FROM session_log_sessions WHERE tenant_id = %s AND session_id = ANY(%s)", (tenant, sessions))

    async def _delete_quiet(self, tenant: str, sessions: list[str], now: datetime, quiet_since: datetime) -> list[str]:
        """Purges sessions that never ended and went quiet; returns the ones it purged.

        The sessions were picked a moment ago, and a late write may have arrived since. So: lock the session rows (a writer takes a
        shared lock on its row, so this waits for one that is mid-write and keeps out new ones), THEN look again, in a fresh statement, for
        an entry newer than `quiet_since`; a session with one is alive and is left alone. The rest are marked ended (so a straggler is
        refused from now on), flagged "cleanup pending", and their entries deleted, in the one transaction. Then the blobs; only when they
        are gone is the flag cleared, so a failed cleanup is picked up again by the next run. The session row stays (marked ended) and is
        removed by the normal rule one retention period later, so a straggler cannot bring the session back to life in the meantime."""
        async with self._pool.connection() as conn, conn.transaction():
            cur = await conn.execute(
                "SELECT session_id FROM session_log_sessions WHERE tenant_id = %s AND session_id = ANY(%s::text[]) AND ended_at IS NULL FOR UPDATE",
                (tenant, sessions))
            locked = [r[0] for r in await cur.fetchall()]
            cur = await conn.execute(  # a new statement, so it sees what a writer that just committed wrote
                "SELECT s.session_id FROM session_log_sessions s WHERE s.tenant_id = %s AND s.session_id = ANY(%s::text[]) AND NOT EXISTS"
                " (SELECT 1 FROM session_log_entries e WHERE e.tenant_id = s.tenant_id AND e.session_id = s.session_id AND e.created_at >= %s)",
                (tenant, locked, quiet_since))
            eligible = [r[0] for r in await cur.fetchall()]
            if eligible:
                await conn.execute(
                    "UPDATE session_log_sessions SET ended_at = %s, blob_cleanup_pending = true WHERE tenant_id = %s AND session_id = ANY(%s)",
                    (now, tenant, eligible))
                await conn.execute("DELETE FROM session_log_entries WHERE tenant_id = %s AND session_id = ANY(%s)", (tenant, eligible))
        if eligible:
            await self._delete_blobs_and_clear(tenant, eligible)
        return eligible

    async def _finish_pending_cleanups(self, tenant: str) -> None:
        while True:
            sessions = await self._candidates(
                "SELECT session_id FROM session_log_sessions WHERE tenant_id = %s AND blob_cleanup_pending LIMIT %s", (tenant, self._batch))
            if not sessions:
                return
            await self._delete_blobs_and_clear(tenant, sessions)

    async def _delete_blobs_and_clear(self, tenant: str, sessions: list[str]) -> None:
        for session_id in sessions:
            await self._blobs.delete_prefix(blob_prefix(tenant, session_id))
        async with self._pool.connection() as conn, conn.transaction():
            await conn.execute("UPDATE session_log_sessions SET blob_cleanup_pending = false WHERE tenant_id = %s AND session_id = ANY(%s)",
                               (tenant, sessions))
