"""The writer loop: read a batch from the source, store it, repeat. Nothing here is specific to a source or to Postgres."""
import logging
import threading
import time

from audit_writer.sources import EventSource
from audit_writer.store import PostgresAuditStore

log = logging.getLogger("audit_writer")


class AuditWriter:
    def __init__(self, source: EventSource, store: PostgresAuditStore, batch_size: int = 500, poll_interval_s: float = 0.5,
                 max_backoff_s: float = 30.0):
        self._source, self._store = source, store
        self._batch_size = batch_size
        self._poll_interval_s = poll_interval_s
        self._max_backoff_s = max_backoff_s
        self._last_lag_log = 0.0
        self.stored = 0  # events written by this process (new ones only)
        self.dead = 0  # records that could not be read, kept as dead letters

    def run_once(self) -> int:
        """Reads and stores one batch. Returns how many records it read (0: nothing to do). An error leaves the stored position
        where it was, so the same batch is read again next time."""
        position = self._store.position(self._source.source_id)
        batch = self._source.read(position, self._batch_size)
        if not len(batch) and batch.next_position is None:
            return 0
        self.stored += self._store.write_batch(self._source.source_id, batch.events, batch.next_position, batch.dead_letters)
        self.dead += len(batch.dead_letters)
        if batch.dead_letters:
            log.warning("kept %d unreadable record(s) as dead letters", len(batch.dead_letters))
        self._log_lag()
        return len(batch)

    def _log_lag(self, every_s: float = 30.0) -> None:
        """The number to alert on for a stream source: events waiting that the writer has not stored yet."""
        lag = getattr(self._source, "lag", None)
        if lag is not None and time.monotonic() - self._last_lag_log >= every_s:
            self._last_lag_log = time.monotonic()
            try:
                log.info("audit writer lag: %d event(s) behind the stream", lag())
            except Exception:  # a lag reading must never stop the writer
                log.debug("could not read the lag", exc_info=True)

    def run_forever(self, stop: threading.Event) -> None:
        """Until `stop` is set. A failure (the database or the source is unavailable) is logged and retried with backoff; the
        stream keeps the events meanwhile, so nothing is lost and no agent is held up."""
        backoff = self._poll_interval_s
        while not stop.is_set():
            try:
                busy = self.run_once()
                backoff = self._poll_interval_s
                if not busy:
                    stop.wait(self._poll_interval_s)
            except Exception:
                log.exception("audit writer: batch failed, retrying in %.1fs", backoff)
                stop.wait(backoff)
                backoff = min(backoff * 2, self._max_backoff_s)
