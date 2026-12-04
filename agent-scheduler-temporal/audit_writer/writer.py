"""The writer loop: read a batch from the source, store it, repeat. Nothing here is specific to a source or to Postgres."""
import logging
import threading
import time

from audit_writer.sources import EventSource, SourceFatal
from audit_writer.store import PositionConflict, PostgresAuditStore

log = logging.getLogger("audit_writer")


class AuditWriter:
    def __init__(self, source: EventSource, store: PostgresAuditStore, batch_size: int = 500, poll_interval_s: float = 0.5,
                 max_backoff_s: float = 30.0):
        self._source, self._store = source, store
        self._batch_size = batch_size
        self._poll_interval_s = poll_interval_s
        self._max_backoff_s = max_backoff_s
        self._last_lag_log = 0.0
        self._stored_position: str | None = None  # the position in the database as far as this process knows
        self.stored = 0  # events written by this process (new ones only)
        self.dead = 0  # records that could not be read, kept as dead letters

    def run_once(self) -> int:
        """Reads and stores one batch. Returns how many records it read (0: nothing to do). An error leaves the stored position
        where it was, so the same batch is read again next time."""
        position = self._store.position(self._source.source_id)
        self._stored_position = position  # what the database holds: the lag is measured from here
        batch = self._source.read(position, self._batch_size)
        if not len(batch) and batch.next_position is None:
            self._log_lag()  # also when idle, so that the figure comes back down to zero once the writer has caught up
            return 0
        set_aside = self._store.dead_lettered
        self.stored += self._store.write_batch(self._source.source_id, batch.events, batch.next_position, batch.dead_letters, batch.positions,
                                               expected_position=position)
        self._stored_position = batch.next_position or position  # committed now
        dead = len(batch.dead_letters) + (self._store.dead_lettered - set_aside)  # unreadable records, and events the database could not take
        self.dead += dead
        if dead:
            log.warning("kept %d record(s) that could not be stored as dead letters", dead)
        self._log_lag()
        return len(batch)

    def _log_lag(self, every_s: float = 30.0) -> None:
        """The number to alert on for a stream source: events waiting that the writer has not stored yet."""
        lag = getattr(self._source, "lag", None)
        if lag is not None and time.monotonic() - self._last_lag_log >= every_s:
            self._last_lag_log = time.monotonic()
            try:
                behind = lag(self._stored_position)
                log.info("audit writer lag: %s behind the stream", "unknown (could not be measured)" if behind is None else f"{behind} event(s)")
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
            except (SourceFatal, PositionConflict):
                log.critical("audit writer: the source (or another writer) needs a person; stopping (nothing is stored until it is resolved)", exc_info=True)
                raise
            except Exception:
                log.exception("audit writer: batch failed, retrying in %.1fs", backoff)
                self._log_lag()  # a stalled writer must not leave the lag figure silent: Kafka keeps accepting events meanwhile
                stop.wait(backoff)
                backoff = min(backoff * 2, self._max_backoff_s)
