"""Where the writer reads events from. A source is stateless: it is told the position to continue from and returns
the next batch and the position after it. The writer stores that position in the database in the same transaction as
the events, so a crash can never lose or double-count a batch.

Events it cannot parse are returned as dead letters (kept, with the error), never as a reason to stop."""
import fcntl
import os
import zlib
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


# A record (one line) larger than this is not an event we produce (the arguments are cut far below it): it is set aside as a dead letter, and it is
# read in bounded pieces, never loaded whole, so a runaway line cannot exhaust the writer's memory.
MAX_RECORD_BYTES = 256 * 1024
TAIL_BYTES = 64  # past PREFIX_CHECK_BYTES, how much of the consumed file (ending at the stored offset) the position's checksum covers
# Up to this much consumed file, the position's checksum covers ALL of it, so a rewrite anywhere in the consumed part is noticed, not only at its
# end. It is read again on every poll (cheap at this size), which is why it has a limit; past it only the last TAIL_BYTES are checked. This file
# source is a development stand-in: the durable guarantee comes from Kafka, not from checking a file.
PREFIX_CHECK_BYTES = 16 * 1024 * 1024
DEAD_LETTER_TEXT = 10_000  # the most of a bad record (or of an error message) that is kept


class _Consumed:
    """The checksum of the consumed part of the file, kept up to date from the very bytes the records are parsed from. The position written at
    the end of a read therefore describes exactly the bytes of that batch, even if the file is changed (an in-place recovery, say) while the
    batch is being read: re-reading the file afterwards to compute it could describe different bytes than the ones that were parsed."""

    def __init__(self, offset: int, prefix_crc: int | None, tail: bytes):
        self.offset = offset
        self._crc = prefix_crc  # of [0, offset) while that is within PREFIX_CHECK_BYTES, else None
        self._tail = tail  # the last TAIL_BYTES consumed

    def feed(self, data: bytes) -> None:
        self.offset += len(data)
        if self._crc is not None:
            self._crc = zlib.crc32(data, self._crc) if self.offset <= PREFIX_CHECK_BYTES else None
        self._tail = (self._tail + data)[-TAIL_BYTES:]

    def copy(self) -> "_Consumed":
        c = _Consumed(self.offset, self._crc, self._tail)
        return c

    @property
    def checksum(self) -> int:
        return self._crc if self._crc is not None else zlib.crc32(self._tail)


class FileSource:
    """Reads the JSON-lines file that fakes.audit_publisher.FileAuditPublisher writes. The position is `inode:offset:checksum`: where the
    consumed part of the file ends, and a checksum of that consumed part (all of it up to PREFIX_CHECK_BYTES, else its last bytes), so a file
    that was truncated in place and rewritten, then grew back past the offset, is noticed. A last line without its newline is a write in
    progress and is left for the next read."""

    def __init__(self, path: str):
        self.path = os.path.abspath(path)
        self.source_id = f"file:{self.path}"

    def read(self, position: str | None, max_events: int) -> Batch:
        stored_inode, start, stored_crc = self._parse(position)
        try:
            f = open(self.path, "rb")
        except FileNotFoundError:
            if start:
                raise SourceFatal(f"{self.path} is gone but the writer had read {start} bytes of it")
            return Batch()  # the publisher has not written anything yet
        with f:
            try:
                # A shared lock: the publisher holds an exclusive one while it writes, and takes a failed write back (truncates it) before it
                # lets go, so under this lock the reader never sees an event that is about to be rolled back. A busy writer: try next poll.
                fcntl.flock(f.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return Batch()
            stat = os.fstat(f.fileno())  # the file we actually have open: a path that is replaced meanwhile cannot mix two files into one batch
            if stored_inode is not None and stored_inode != stat.st_ino:
                raise SourceFatal(f"{self.path} is a different file from the one the stored position belongs to (rotated or replaced)")
            if stat.st_size < start:
                raise SourceFatal(f"{self.path} is smaller ({stat.st_size}) than the stored position ({start}): it was truncated")
            batch = Batch()
            consumed = _Consumed(0, 0, b"")
            if start:
                if self._last_byte(f, start) != b"\n":  # a position is always just after a newline
                    raise SourceFatal(f"{self.path}: the stored position {start} is not at the start of a line")
                crc, tail = self._checksum(f, start)  # one pass: the checksum that is checked and the tail that is carried on come from the same bytes
                if stored_crc is not None and crc != stored_crc:
                    raise SourceFatal(f"{self.path}: the bytes before the stored position {start} are not the ones that were read (the file was truncated and rewritten?)")
                consumed = _Consumed(start, crc if start <= PREFIX_CHECK_BYTES else None, tail)
            f.seek(start)
            while len(batch) < max_events:
                line = f.readline(MAX_RECORD_BYTES + 1)
                if len(line) > MAX_RECORD_BYTES and not line.endswith(b"\n"):
                    # Read on to the end of the line in bounded pieces, feeding a COPY of the checksum: only if the line is complete is it adopted.
                    # (A huge record still being written is left for later; none of it is held in memory or counted as consumed.)
                    here, trial, size = str(consumed.offset), consumed.copy(), len(line)
                    trial.feed(line)
                    complete = False
                    while True:
                        chunk = f.readline(64 * 1024)
                        if not chunk:
                            break
                        trial.feed(chunk)
                        size += len(chunk)
                        if chunk.endswith(b"\n"):
                            complete = True
                            break
                    if not complete:
                        break
                    consumed = trial
                    batch.dead_letters.append(DeadLetter(here, line[:DEAD_LETTER_TEXT].decode("utf-8", errors="replace"),
                                                         f"record larger than {MAX_RECORD_BYTES} bytes ({size} bytes)"))
                    continue
                if not line.endswith(b"\n"):  # end of file, or a line still being written
                    break
                here = str(consumed.offset)
                consumed.feed(line)
                if not line.strip():
                    continue
                try:
                    # Strict: replacing a bad byte would quietly change the event (a user name, say) and the changed copy would be stored
                    # and hashed as if it were the original. A line that is not valid UTF-8 is kept as it came, as a dead letter.
                    text = line.decode("utf-8").strip()
                    batch.events.append(AuditEvent.from_json(text))
                    batch.positions.append(here)
                except UnicodeDecodeError as e:
                    batch.dead_letters.append(DeadLetter(here, line.decode("utf-8", errors="replace").strip()[:DEAD_LETTER_TEXT],
                                                         f"UnicodeDecodeError: {e}"[:DEAD_LETTER_TEXT]))
                except (ValueError, TypeError, KeyError, RecursionError) as e:  # bad JSON, a missing field, an invalid value, absurd nesting
                    batch.dead_letters.append(DeadLetter(here, text[:DEAD_LETTER_TEXT], f"{type(e).__name__}: {e}"[:DEAD_LETTER_TEXT]))
            if consumed.offset != start:
                batch.next_position = f"{stat.st_ino}:{consumed.offset}:{consumed.checksum}"
            return batch

    @staticmethod
    def _parse(position: str | None) -> tuple[int | None, int, int | None]:
        """(inode, offset, checksum) of a stored position. An older position without a checksum is still understood."""
        if not position:
            return None, 0, None
        parts = position.split(":")
        if len(parts) == 2:
            return int(parts[0]), int(parts[1]), None
        return int(parts[0]), int(parts[1]), int(parts[2])

    @staticmethod
    def _last_byte(f, end: int) -> bytes:
        f.seek(end - 1)
        return f.read(1)

    @staticmethod
    def _checksum(f, end: int) -> tuple[int, bytes]:
        """(CRC-32, last TAIL_BYTES) of the consumed part of the file, [0, end), read once. The CRC covers all of it if it is small enough,
        otherwise only that tail."""
        if end > PREFIX_CHECK_BYTES:
            f.seek(end - TAIL_BYTES)
            tail = f.read(TAIL_BYTES)
            return zlib.crc32(tail), tail
        f.seek(0)
        crc, left, tail = 0, end, b""
        while left:
            chunk = f.read(min(left, 1024 * 1024))
            if not chunk:
                break
            crc, left, tail = zlib.crc32(chunk, crc), left - len(chunk), (tail + chunk)[-TAIL_BYTES:]
        return crc, tail

    def close(self) -> None:
        pass
