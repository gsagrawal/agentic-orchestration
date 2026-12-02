"""FAKED session log, in memory (same interface as PostgresSessionLog, no database).

For tests that run in one process. It keeps what Postgres would reject or hide: one entry per (tenant, session,
seq), first writer wins, a stale attempt is refused, an ended session refuses writes, and a tenant sees only its own sessions."""
from datetime import datetime

from agent_executor.session_log.models import PAYLOAD_MODELS, Entry, Kind, SessionClosed, StaleAttempt, check_id, seq_for
from agent_executor.session_log.scrub import scrub


class InMemorySessionLog:
    def __init__(self):
        self._entries: dict[tuple[str, str, int], Entry] = {}
        self.ended: dict[tuple[str, str], datetime] = {}

    async def append(self, entry: Entry) -> Entry:
        key = (entry.tenant, entry.session_id, entry.seq)
        if entry.kind is not Kind.MODEL_REPLY:  # as the real log does: records are scrubbed, replayed replies are not
            payload = PAYLOAD_MODELS[entry.kind].model_validate(scrub(entry.payload.model_dump(mode="json")))
            entry = Entry(entry.tenant, entry.session_id, entry.step, entry.kind, entry.attempt, payload)
        if (entry.tenant, entry.session_id) in self.ended:
            raise SessionClosed(entry.session_id)
        existing = self._entries.get(key)
        if existing is None:
            self._entries[key] = entry
            return entry
        if existing.attempt > entry.attempt:
            raise StaleAttempt(f"{entry.session_id} seq {entry.seq} was written by attempt {existing.attempt}")
        return existing

    async def get(self, tenant: str, session_id: str, step: int, kind: Kind) -> Entry | None:
        check_id("tenant", tenant)
        return self._entries.get((tenant, session_id, seq_for(step, kind)))

    async def read(self, tenant: str, session_id: str, up_to_seq: int | None = None) -> list[Entry]:
        check_id("tenant", tenant)
        rows = [e for (t, s, _), e in self._entries.items() if t == tenant and s == session_id]
        return sorted((e for e in rows if up_to_seq is None or e.seq <= up_to_seq), key=lambda e: e.seq)

    async def close_session(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        check_id("tenant", tenant)
        self.ended.setdefault((tenant, session_id), ended_at)

    async def close(self) -> None:
        pass
