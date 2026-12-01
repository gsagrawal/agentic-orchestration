"""The session log's interface. The executor depends on this, never on Postgres."""
from datetime import datetime
from typing import Protocol

from session_log.models import Entry, Kind


class SessionLog(Protocol):
    def append(self, entry: Entry) -> Entry:
        """Writes the entry unless one with the same (tenant, session, seq) exists, and returns the stored one.
        Idempotent: a retry gets back what the first attempt wrote. Raises StaleAttempt if the stored entry
        was written by a newer attempt, and SessionClosed if the session has ended."""

    def get(self, tenant: str, session_id: str, step: int, kind: Kind) -> Entry | None: ...

    def read(self, tenant: str, session_id: str, up_to_seq: int | None = None) -> list[Entry]:
        """The session's entries in order, up to and including `up_to_seq`."""

    def close_session(self, tenant: str, session_id: str, ended_at: datetime) -> None:
        """Marks the session ended; the retention clock starts here."""
