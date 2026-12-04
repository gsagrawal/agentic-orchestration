"""Where the writer reads events from. A source is stateless: it is told the position to continue from and returns
the next batch and the position after it. The writer stores that position in the database in the same transaction as
the events, so a crash can never lose or double-count a batch.

Events it cannot parse are returned as dead letters (kept, with the error), never as a reason to stop."""
import os
from dataclasses import dataclass, field
from typing import Protocol

from audit.models import AuditEvent


class SourceError(Exception):
    """The source could not be read right now (a broker hiccup, a missing topic). The writer retries with backoff."""


class SourceFatal(SourceError):
    """The source is in a state the writer must not read past (the file was replaced or truncated, events expired before they were
    stored). Retrying cannot help and carrying on could skip or repeat events silently: the writer stops and a person decides."""


@dataclass
class DeadLetter:
    position: str  # where in the source the bad record was
    raw: str
    error: str


@dataclass
class Batch:
    events: list[AuditEvent] = field(default_factory=list)
    positions: list[str] = field(default_factory=list)  # where each event was read from (parallel to events), for dead letters
    dead_letters: list[DeadLetter] = field(default_factory=list)
    next_position: str | None = None  # None: nothing was read, keep the old position

    def __len__(self) -> int:
        return len(self.events) + len(self.dead_letters)


class EventSource(Protocol):
    source_id: str  # names the stored position; changing it makes the writer start from the beginning

    def read(self, position: str | None, max_events: int) -> Batch: ...

    def close(self) -> None: ...


class FileSource:
    """Reads the JSON-lines file that fakes.audit_publisher.FileAuditPublisher writes. The position is a byte offset. A
    last line without its newline is a write in progress and is left for the next read."""

    def __init__(self, path: str):
        self.path = os.path.abspath(path)
        self.source_id = f"file:{self.path}"

    def read(self, position: str | None, max_events: int) -> Batch:
        stored_inode, _, stored_offset = (position or "").rpartition(":")
        start = int(stored_offset or 0)
        try:
            f = open(self.path, "rb")
        except FileNotFoundError:
            if start:
                raise SourceFatal(f"{self.path} is gone but the writer had read {start} bytes of it")
            return Batch()  # the publisher has not written anything yet
        with f:
            stat = os.fstat(f.fileno())  # the file we actually have open: a path that is replaced meanwhile cannot mix two files into one batch
            if stored_inode and int(stored_inode) != stat.st_ino:
                raise SourceFatal(f"{self.path} is a different file from the one the stored position belongs to (rotated or replaced)")
            if stat.st_size < start:
                raise SourceFatal(f"{self.path} is smaller ({stat.st_size}) than the stored position ({start}): it was truncated")
            batch, offset = Batch(), start
            if start:
                f.seek(start - 1)
                if f.read(1) != b"\n":  # a position is always just after a newline
                    raise SourceFatal(f"{self.path}: the stored position {start} is not at the start of a line")
            f.seek(start)
            while len(batch) < max_events:
                line = f.readline()
                if not line.endswith(b"\n"):  # end of file, or a line still being written
                    break
                here = str(offset)
                offset += len(line)
                if not line.strip():
                    continue
                try:
                    # Strict: replacing a bad byte would quietly change the event (a user name, say) and the changed copy would be stored
                    # and hashed as if it were the original. A line that is not valid UTF-8 is kept as it came, as a dead letter.
                    text = line.decode("utf-8").strip()
                    batch.events.append(AuditEvent.from_json(text))
                    batch.positions.append(here)
                except UnicodeDecodeError as e:
                    batch.dead_letters.append(DeadLetter(here, line.decode("utf-8", errors="replace").strip()[:10_000], f"UnicodeDecodeError: {e}"))
                except (ValueError, TypeError, KeyError, RecursionError) as e:  # bad JSON, a missing field, an invalid value, absurd nesting
                    batch.dead_letters.append(DeadLetter(here, text[:10_000], f"{type(e).__name__}: {e}"))
            batch.next_position = f"{stat.st_ino}:{offset}" if offset != start else None
            return batch

    def close(self) -> None:
        pass
