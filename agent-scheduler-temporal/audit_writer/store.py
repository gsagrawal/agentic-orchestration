"""The audit store on Postgres. Append-only for the writer role; every event is chained to the one before it in its tenant.

One transaction per batch: the events, the tenants' chain heads, the source position and any dead letters commit
together or not at all. A duplicate event (the stream delivers at least once) is recognised by its id and skipped; it
is never chained, so a replayed batch changes nothing."""
import json
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

import psycopg
from psycopg import sql
from psycopg_pool import ConnectionPool

from audit.models import AuditEvent
from audit_writer.chain import GENESIS, link
from audit_writer.sources import DeadLetter

INSERT_EVENT = """
INSERT INTO audit_events (ts, event_id, tenant_id, user_id, agent_id, agent_version, session_id, step, log_point, tool,
                          decision, reason, args, body, chain_seq, prev_hash, hash)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def _bad_text(value) -> str | None:
    """A NUL character or a lone surrogate anywhere in a JSON-like value (strings, dict keys and values, lists)."""
    if isinstance(value, str):
        if "\x00" in value:
            return "the event has a NUL character"
        if any(0xD800 <= ord(c) <= 0xDFFF for c in value):
            return "the event has a character that is not valid text"
        return None
    if isinstance(value, dict):
        for k, v in value.items():
            if (problem := _bad_text(k) or _bad_text(v)) is not None:
                return problem
    elif isinstance(value, (list, tuple)):
        for v in value:
            if (problem := _bad_text(v)) is not None:
                return problem
    return None


def unstorable(event: AuditEvent) -> str | None:
    """Why Postgres could never store this event, or None. Text and jsonb columns refuse a NUL character and a lone surrogate: either
    would make the batch fail on every retry and stop the writer for good, so such an event is set aside as a dead letter instead."""
    problem = _bad_text(asdict(event))
    return f"ValueError: {problem}" if problem else None


def parse_ts(ts: str) -> datetime:
    """The event's time as an aware datetime. Raises ValueError for text that is not ISO 8601 with a time zone."""
    parsed = datetime.fromisoformat(ts)
    if parsed.tzinfo is None:
        raise ValueError(f"time {ts!r} has no time zone")
    return parsed.astimezone(timezone.utc)


class PostgresAuditStore:
    def __init__(self, dsn: str, max_connections: int = 4):
        self._pool = ConnectionPool(dsn, min_size=1, max_size=max_connections, open=True)
        self.dead_lettered = 0  # events this process set aside because they could not be stored (the sources count their own)

    def close(self) -> None:
        self._pool.close()

    def position(self, source_id: str) -> str | None:
        with self._pool.connection() as conn:
            row = conn.execute("SELECT position FROM audit_offsets WHERE source_id = %s", (source_id,)).fetchone()
        return row[0] if row else None

    def write_batch(self, source_id: str, events: list[AuditEvent], next_position: str | None,
                    dead_letters: list[DeadLetter], positions: list[str] | None = None) -> int:
        """Stores a batch and moves the source position, atomically. Returns how many events were new. `positions` says where each
        event was read from; an event the database could never take (see unstorable) is kept as a dead letter at that place instead
        of failing the batch for ever."""
        good: list[tuple[AuditEvent, datetime]] = []
        for i, event in enumerate(events):
            problem = unstorable(event)
            if problem is None:
                try:
                    good.append((event, parse_ts(event.ts)))
                    continue
                except ValueError as e:
                    problem = f"ValueError: {e}"
            where = positions[i] if positions and i < len(positions) else str(next_position)
            dead_letters = [*dead_letters, DeadLetter(where, event.to_json()[:10_000], problem)]
            self.dead_lettered += 1
        new = 0
        with self._pool.connection() as conn, conn.transaction():
            if good:
                new = self._store_events(conn, good)
            for dl in dead_letters:
                conn.execute("INSERT INTO audit_dead_letters (source_id, position, raw, error) VALUES (%s, %s, %s, %s)",
                             (source_id, dl.position, dl.raw, dl.error))
            if next_position is not None:
                conn.execute(
                    "INSERT INTO audit_offsets (source_id, position) VALUES (%s, %s)"
                    " ON CONFLICT (source_id) DO UPDATE SET position = EXCLUDED.position, updated_at = now()",
                    (source_id, next_position))
        return new

    def _store_events(self, conn, good: list[tuple[AuditEvent, datetime]]) -> int:
        tenants = sorted({e.tenant for e, _ in good})
        for tenant in tenants:  # make sure each tenant has a chain head, then lock them in a fixed order (no deadlocks)
            conn.execute("INSERT INTO audit_chain_heads (tenant_id, seq, hash) VALUES (%s, 0, %s) ON CONFLICT DO NOTHING",
                         (tenant, GENESIS))
        heads = {t: (seq, bytes(h)) for t, seq, h in conn.execute(
            "SELECT tenant_id, seq, hash FROM audit_chain_heads WHERE tenant_id = ANY(%s) ORDER BY tenant_id FOR UPDATE", (tenants,))}
        known = {r[0] for r in conn.execute("SELECT event_id FROM audit_events WHERE event_id = ANY(%s)", ([e.event_id for e, _ in good],))}
        new = 0
        for event, ts in good:
            if event.event_id in known:
                continue  # a duplicate (earlier batch, or earlier in this one): never chained twice
            known.add(event.event_id)
            seq, prev = heads[event.tenant]
            body = event.to_json()
            digest = link(prev, body)
            conn.execute(INSERT_EVENT, (
                ts, event.event_id, event.tenant, event.user, event.agent_id, event.agent_version, event.session_id, event.step,
                event.log_point, event.tool, event.decision, event.reason, json.dumps(event.args), body, seq + 1, prev, digest))
            heads[event.tenant] = (seq + 1, digest)
            new += 1
        for tenant, (seq, digest) in heads.items():
            conn.execute("UPDATE audit_chain_heads SET seq = %s, hash = %s WHERE tenant_id = %s", (seq, digest, tenant))
        return new

    def verify_chain(self, tenant: str, check_head: bool = True) -> list[str]:
        """Re-computes a tenant's chain from the stored rows. Returns what is wrong (empty means intact): a gap or reorder in
        the sequence, a hash that does not match, a stored column that disagrees with the event body, or a head that does
        not match the last row (skipped with check_head=False, for a role that cannot read the heads). It reads every row
        of the tenant."""
        problems: list[str] = []
        with self._pool.connection() as conn, conn.transaction():
            # One snapshot for the rows and the head: the writer may commit a batch while this runs, and a head newer than the rows
            # would look like tampering.
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))  # for the reader role's policy
            rows = conn.execute(
                "SELECT chain_seq, prev_hash, hash, body, event_id, tenant_id, user_id, agent_id, agent_version, session_id, step,"
                " log_point, tool, decision, reason, args, ts FROM audit_events WHERE tenant_id = %s ORDER BY chain_seq", (tenant,)).fetchall()
            head = conn.execute("SELECT seq, hash FROM audit_chain_heads WHERE tenant_id = %s", (tenant,)).fetchone() if check_head else None
        prev, expected_seq = GENESIS, 1
        for (seq, prev_hash, digest, body, event_id, t, user, agent, version, session, step, log_point, tool, decision, reason, args, ts) in rows:
            if seq != expected_seq:
                problems.append(f"sequence: expected {expected_seq}, found {seq} (event {event_id})")
            if bytes(prev_hash) != prev:
                problems.append(f"event {event_id}: prev_hash does not match the previous event")
            if bytes(digest) != link(bytes(prev_hash), body):
                problems.append(f"event {event_id}: hash does not match its body")
            try:
                event = AuditEvent.from_json(body)
            except (ValueError, TypeError, KeyError) as e:  # a damaged body is a finding, not a crash
                problems.append(f"event {event_id}: its body is not a valid event ({type(e).__name__})")
                prev, expected_seq = bytes(digest), seq + 1
                continue
            stored = (event_id, t, user, agent, version, session, step, log_point, tool, decision, reason, args)
            parsed = (event.event_id, event.tenant, event.user, event.agent_id, event.agent_version, event.session_id, event.step,
                      event.log_point, event.tool, event.decision, event.reason, event.args)
            if stored != parsed or parse_ts(event.ts) != ts:
                problems.append(f"event {event_id}: its columns differ from its body")
            prev, expected_seq = bytes(digest), seq + 1
        if check_head and (head is None and rows or head is not None and (head[0] != expected_seq - 1 or bytes(head[1]) != prev)):
            problems.append("the chain head does not match the last stored event")
        return problems

    def query(self, tenant: str, agent_id: str | None = None, since: datetime | None = None, until: datetime | None = None,
              limit: int = 1000) -> list[AuditEvent]:
        """A tenant's events, oldest first, optionally for one agent and a time range ("what did agent X do last Tuesday")."""
        stmt = "SELECT body FROM audit_events WHERE tenant_id = %s"
        params: list = [tenant]
        if agent_id is not None:
            stmt, params = stmt + " AND agent_id = %s", params + [agent_id]
        if since is not None:
            stmt, params = stmt + " AND ts >= %s", params + [since]
        if until is not None:
            stmt, params = stmt + " AND ts < %s", params + [until]
        with self._pool.connection() as conn, conn.transaction():
            conn.execute("SELECT set_config('app.tenant_id', %s, true)", (tenant,))
            return [AuditEvent.from_json(r[0]) for r in conn.execute(stmt + " ORDER BY ts, chain_seq LIMIT %s", (*params, limit))]


def ensure_partitions(owner_dsn: str, start: datetime, days: int) -> list[str]:
    """Creates the daily partitions of audit_events for `days` days from `start` (UTC), if missing. Run by the schema owner
    (a scheduled job), not by the writer, which has no right to create tables. An event whose day has no partition goes to the
    default partition, so a missed run never loses data, but create partitions BEFORE their day: a day that already has rows in
    the default partition cannot be given a partition later without moving them first."""
    created = []
    day = start.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    with psycopg.connect(owner_dsn, autocommit=True) as conn:
        for _ in range(days):
            nxt = day + timedelta(days=1)
            name = f"audit_events_{day:%Y%m%d}"
            if conn.execute("SELECT to_regclass(%s)", (name,)).fetchone()[0] is None:
                _create_partition(conn, name, day, nxt)
                created.append(name)
            day = nxt
    return created


def _create_partition(conn, name: str, day: datetime, nxt: datetime) -> None:
    create = sql.SQL("CREATE TABLE {} PARTITION OF audit_events FOR VALUES FROM ({}) TO ({})").format(
        sql.Identifier(name), sql.Literal(day), sql.Literal(nxt))
    try:
        with conn.transaction():
            conn.execute(create)
    except psycopg.errors.CheckViolation:
        # Events of this day are already in the default partition (a fresh install, or a missed run), and Postgres will not make a
        # partition over them. Move them: take the default out, make the partition, copy the day's rows across, put the default back.
        # The writer's inserts fail for the moment this lasts and are retried (nothing is lost).
        rows = sql.SQL("SELECT * FROM audit_events_default WHERE ts >= {} AND ts < {}").format(sql.Literal(day), sql.Literal(nxt))
        with conn.transaction():
            conn.execute("LOCK TABLE audit_events IN ACCESS EXCLUSIVE MODE")
            conn.execute("ALTER TABLE audit_events DETACH PARTITION audit_events_default")
            conn.execute(create)
            conn.execute(sql.SQL("INSERT INTO audit_events ") + rows)
            conn.execute(sql.SQL("DELETE FROM audit_events_default WHERE ts >= {} AND ts < {}").format(sql.Literal(day), sql.Literal(nxt)))
            conn.execute("ALTER TABLE audit_events ATTACH PARTITION audit_events_default DEFAULT")
