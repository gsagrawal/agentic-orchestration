"""Reads audit events from a Kafka topic for the writer.

The position is stored by the writer in Postgres, in the same transaction as the events (not committed to Kafka), so the
consumer assigns every partition itself and seeks to the stored offsets: there is no consumer group and no rebalancing. That
means ONE writer reads the whole topic; running several needs partition ownership, which is not built (see
docs/poc-vs-production.md).

The position is a JSON object {partition: next offset to read}. The consumer is kept open between reads and only seeks when the
writer asks for a position other than the one it is already at (after a failed write, or at start-up)."""
import json
import logging

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from audit.kafka_config import KafkaSettings
from audit.models import AuditEvent
from audit_writer.sources import Batch, DeadLetter, SourceError, SourceFatal

log = logging.getLogger("audit_writer")


def consumer_config(settings: KafkaSettings) -> dict:
    return {
        "bootstrap.servers": settings.bootstrap,
        "client.id": "audit-writer",
        "group.id": "audit-writer-unused",  # the client insists on one; nothing is committed to it
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        # "error", not "earliest": if retention removes events the writer has not read, a fetch below the oldest kept offset must FAIL, not quietly
        # jump forward and let the writer store a position past the gap. Partitions with no stored position start from OFFSET_BEGINNING explicitly.
        "auto.offset.reset": "error",
        "enable.partition.eof": False,
        **settings.extra,
    }


def decode_position(position: str | None) -> dict[int, int]:
    return {int(p): int(o) for p, o in json.loads(position).items()} if position else {}


def encode_position(offsets: dict[int, int]) -> str:
    return json.dumps({str(p): o for p, o in sorted(offsets.items())}, separators=(",", ":"))


class KafkaSource:
    def __init__(self, settings: KafkaSettings, poll_timeout_s: float = 1.0, consumer=None):
        self._topic = settings.topic
        self.source_id = f"kafka:{settings.topic}"
        self._poll_timeout_s = poll_timeout_s
        self._consumer = consumer or Consumer(consumer_config(settings))
        self._at: dict[int, int] | None = None  # where the consumer actually is (partition -> next offset); None: unknown, seek

    def _partitions(self) -> list[int]:
        meta = self._consumer.list_topics(self._topic, timeout=10).topics.get(self._topic)
        if meta is None or meta.error is not None:
            raise SourceError(f"topic {self._topic} is not available: {meta.error if meta else 'unknown topic'}")
        return sorted(meta.partitions)

    def _seek(self, partitions: list[int], wanted: dict[int, int]) -> dict[int, int]:
        target = {p: wanted.get(p, OFFSET_BEGINNING) for p in partitions}
        for p, offset in target.items():
            if offset >= 0:  # data that expired before it was read cannot be recovered: stop and say so, do not skip it silently
                low, _ = self._consumer.get_watermark_offsets(TopicPartition(self._topic, p), timeout=10)
                if offset < low:
                    raise SourceFatal(f"partition {p}: the writer is at offset {offset} but the oldest kept event is {low}: events "
                                      "expired before they were stored. Decide what to do (alert, then set the position past them).")
        self._consumer.assign([TopicPartition(self._topic, p, o) for p, o in target.items()])
        return target

    def read(self, position: str | None, max_events: int) -> Batch:
        wanted = decode_position(position)
        try:
            partitions = self._partitions()
            expected = {p: wanted.get(p, OFFSET_BEGINNING) for p in partitions}
            if self._at != expected:
                self._at = self._seek(partitions, wanted)
            messages = self._consumer.consume(num_messages=max_events, timeout=self._poll_timeout_s)
            batch, nxt = Batch(), dict(self._at)
            for m in messages:
                if m.error() is not None:
                    if m.error().code() == KafkaError._AUTO_OFFSET_RESET:  # the position is outside what Kafka still has: events expired unread
                        raise SourceFatal(f"events expired before they were stored (the fetch position is outside the topic's retained range): {m.error()}")
                    raise SourceError(f"Kafka error: {m.error()}")
                p, offset = m.partition(), m.offset()
                nxt[p] = offset + 1
                try:
                    batch.events.append(AuditEvent.from_json(m.value().decode("utf-8")))
                    batch.positions.append(f"{p}:{offset}")
                except (ValueError, TypeError, KeyError, AttributeError, RecursionError) as e:  # not JSON, not an event, bad value, absurd nesting
                    raw = (m.value() or b"").decode("utf-8", errors="replace")[:10_000]
                    batch.dead_letters.append(DeadLetter(f"{p}:{offset}", raw, f"{type(e).__name__}: {e}"))
        except BaseException:
            self._at = None  # the consumer may have moved on without the writer storing it: seek again next time
            raise
        self._at = nxt
        if messages:
            batch.next_position = encode_position({p: o for p, o in nxt.items() if o >= 0})
        return batch

    def lag(self) -> int:
        """Events in the topic the writer has not read yet (the number to alert on: a growing lag means the writer is behind or down)."""
        total = 0
        for p, at in (self._at or {}).items():
            _, high = self._consumer.get_watermark_offsets(TopicPartition(self._topic, p), timeout=10)
            total += max(0, high - (at if at >= 0 else 0))
        return total

    def close(self) -> None:
        self._consumer.close()
