"""FAKED audit stream: one JSON line per event in a file (stands in for Kafka; same interface as a real publisher).

`publish` returns after the line is flushed to disk, which is this fake's meaning of "acknowledged". Several
worker processes can share one file: each write takes an exclusive lock, so lines never interleave. The audit
writer service reads the same file (see audit_writer/sources.py). `FailingAudit` makes it unavailable on demand."""
import fcntl
import os
import threading
import time

from audit.models import AuditEvent
from audit.publisher import AuditUnavailable


class FileAuditPublisher:
    def __init__(self, path: str, lock_timeout_s: float = 10.0):
        self.path = path
        self._lock_timeout_s = lock_timeout_s  # how long to wait for the file lock before giving up (a stalled holder must not stall us)
        self._lock = threading.Lock()
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)

    def publish(self, event: AuditEvent) -> None:
        line = (event.to_json() + "\n").encode()
        if not self._lock.acquire(timeout=self._lock_timeout_s):  # another thread of this process holds it and is not finishing
            raise AuditUnavailable(f"timed out waiting {self._lock_timeout_s}s for another writer of {self.path}")
        try:
            try:
                fd = os.open(self.path, os.O_RDWR | os.O_APPEND | os.O_CREAT, 0o644)
                try:
                    self._flock(fd)  # between processes; the thread lock covers this process
                    size = os.fstat(fd).st_size
                    if size and os.pread(fd, 1, size - 1) != b"\n":
                        line = b"\n" + line  # an earlier write was torn (disk full, a kill): end its line, so this event stands alone
                    try:
                        if os.write(fd, line) != len(line):  # one write call, so a line is never split by another process
                            raise OSError("short write")
                        os.fsync(fd)
                        if size == 0:  # a new file: its directory entry has to reach the disk too, or a crash can lose the whole file
                            dir_fd = os.open(os.path.dirname(os.path.abspath(self.path)), os.O_RDONLY)
                            try:
                                os.fsync(dir_fd)
                            finally:
                                os.close(dir_fd)
                    except OSError:
                        os.ftruncate(fd, size)  # take back a partial write, so a retry starts clean
                        raise
                finally:
                    os.close(fd)  # also releases the lock
            except OSError as e:
                raise AuditUnavailable(f"could not write {self.path}: {e}") from e
        finally:
            self._lock.release()

    def _flock(self, fd: int) -> None:
        """The exclusive file lock, waited for at most lock_timeout_s: a live process that holds it and stops must not make this
        thread wait for ever (the lock is released when its holder exits, but a stalled one never does)."""
        deadline = time.monotonic() + self._lock_timeout_s
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise AuditUnavailable(f"timed out waiting {self._lock_timeout_s}s for the lock on {self.path}") from None
                time.sleep(0.01)

    def read_all(self) -> list[AuditEvent]:
        """The events in the file, for tests. A line that is not an event (a torn write) is skipped, as the audit writer keeps
        such a line aside as a dead letter instead of stopping on it."""
        if not os.path.exists(self.path):
            return []
        events = []
        with open(self.path, "rb") as f:
            for line in f.read().splitlines():
                try:
                    events.append(AuditEvent.from_json(line.decode()))
                except (ValueError, TypeError, KeyError):
                    continue
        return events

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
