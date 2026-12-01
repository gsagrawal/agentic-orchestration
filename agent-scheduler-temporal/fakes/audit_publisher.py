"""FAKED audit stream: one JSON line per event in a file (stands in for Kafka; same interface as a real publisher).

`publish` returns after the line is flushed to disk, which is this fake's meaning of "acknowledged". Several
worker processes can share one file: each write takes an exclusive lock, so lines never interleave. The audit
writer service reads the same file (see audit_writer/sources.py). `FailingAudit` makes it unavailable on demand."""
import fcntl
import os
import threading

from audit.models import AuditEvent
from audit.publisher import AuditUnavailable


class FileAuditPublisher:
    def __init__(self, path: str):
        self.path = path
        self._lock = threading.Lock()
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)

    def publish(self, event: AuditEvent) -> None:
        line = event.to_json() + "\n"
        try:
            with self._lock, open(self.path, "ab") as f:
                fcntl.flock(f, fcntl.LOCK_EX)  # between processes; the thread lock covers this process
                f.write(line.encode())
                f.flush()
                os.fsync(f.fileno())
        except OSError as e:
            raise AuditUnavailable(f"could not write {self.path}: {e}") from e

    def read_all(self) -> list[AuditEvent]:
        if not os.path.exists(self.path):
            return []
        with open(self.path, "rb") as f:
            return [AuditEvent.from_json(l.decode()) for l in f.read().splitlines() if l.strip()]

    def close(self) -> None:
        pass


class FailingAudit:
    """Wraps a publisher and fails the first `failures` publishes (or all of them when failures is None)."""

    def __init__(self, inner, failures: int | None = None):
        self._inner = inner
        self.failures = failures
        self.attempts = 0

    def publish(self, event: AuditEvent) -> None:
        self.attempts += 1
        if self.failures is None or self.attempts <= self.failures:
            raise AuditUnavailable("the audit stream is down (fake)")
        self._inner.publish(event)

    def close(self) -> None:
        self._inner.close()
