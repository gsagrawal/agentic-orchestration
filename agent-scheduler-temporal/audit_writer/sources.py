"""Where the writer reads events from. A source is stateless: it is told the position to continue from and returns
the next batch and the position after it. The writer stores that position in the database in the same transaction as
the events, so a crash can never lose or double-count a batch.

Events it cannot parse are returned as dead letters (kept, with the error), never as a reason to stop."""
import os
from dataclasses import dataclass, field
from typing import Protocol

from audit.models import AuditEvent


class SourceError(Exception):
    """The source is in a state the writer cannot read past (for example the file shrank). Needs a person."""


@dataclass
class DeadLetter:
    position: str  # where in the source the bad record was
    raw: str
    error: str


@dataclass
class Batch:
    events: list[AuditEvent] = field(default_factory=list)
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
        start = int(position or 0)
        try:
            size = os.path.getsize(self.path)
        except FileNotFoundError:
            return Batch()  # the publisher has not written anything yet
        if size < start:
            raise SourceError(f"{self.path} is smaller ({size}) than the stored position ({start}): it was truncated or replaced")
        batch, offset = Batch(), start
        with open(self.path, "rb") as f:
            f.seek(start)
            while len(batch) < max_events:
                line = f.readline()
                if not line.endswith(b"\n"):  # end of file, or a line still being written
                    break
                here = str(offset)
                offset += len(line)
                text = line.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    batch.events.append(AuditEvent.from_json(text))
                except (ValueError, TypeError, KeyError) as e:  # bad JSON, a missing field, an invalid value
                    batch.dead_letters.append(DeadLetter(here, text[:10_000], f"{type(e).__name__}: {e}"))
        batch.next_position = str(offset) if offset != start else None
        return batch

    def close(self) -> None:
        pass
