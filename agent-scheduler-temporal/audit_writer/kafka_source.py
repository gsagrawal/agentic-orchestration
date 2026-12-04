"""Reads audit events from a Kafka topic for the writer.

The position is stored by the writer in Postgres, in the same transaction as the events (not committed to Kafka), so the
consumer assigns every partition itself and seeks to the stored offsets: there is no consumer group and no rebalancing. That
means ONE writer reads the whole topic; running several needs partition ownership, which is not built (see
docs/poc-vs-production.md).

The position is a JSON object {partition: next offset to read}. The consumer is kept open between reads and only seeks when the
writer asks for a position other than the one it is already at (after a failed write, or at start-up)."""
import json
import logging

from confluent_kafka import Consumer, KafkaError, TopicPartition

from audit.kafka_config import KafkaSettings
from audit.models import AuditEvent
from audit_writer.sources import Batch, DeadLetter, SourceError, SourceFatal

log = logging.getLogger("audit_writer")


def consumer_config(settings: KafkaSettings) -> dict:
    return {
        "bootstrap.servers": settings.bootstrap,
        "client.id": "audit-writer",
        "group.id": "audit-writer-unused",  # the client insists on one; nothing is committed to it
        **settings.extra,  # TLS, SASL and the like
        # Set AFTER the extras, so a deployment cannot switch them back: nothing is committed to Kafka (the writer keeps its position in Postgres), and
        # "error", not "earliest": if retention removes events the writer has not read, a fetch below the oldest kept offset must FAIL, not quietly
        # jump forward and let the writer store a position past the gap.
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
        "enable.partition.eof": False,  # an end-of-partition notice among the messages is not an error, and must not be able to make a read fail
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
        # The concrete offset chosen as the start of a partition that has no stored position yet. It is kept until a stored position holds it: if a
        # write fails and retention removes that offset meanwhile, the retry must still ask for it (and find it gone) instead of silently starting at
        # whatever is oldest now.
        self._initial: dict[int, int] = {}

    def _partitions(self) -> list[int]:
        meta = self._consumer.list_topics(self._topic, timeout=10).topics.get(self._topic)
        if meta is None or meta.error is not None:
            raise SourceError(f"topic {self._topic} is not available: {meta.error if meta else 'unknown topic'}")
        return sorted(meta.partitions)

    def _resolve(self, partitions: list[int], wanted: dict[int, int]) -> dict[int, int]:
        """A concrete offset for every partition: the stored one, or, for a partition with none (the first read, a partition added later, a
        partition that was empty), the oldest offset the topic has now, chosen once and remembered."""
        target = {}
        for p in partitions:
            if p in wanted:
                target[p] = wanted[p]
            else:
                if p not in self._initial:
                    self._initial[p] = self._consumer.get_watermark_offsets(TopicPartition(self._topic, p), timeout=10)[0]
                target[p] = self._initial[p]
        return target

    def _seek(self, target: dict[int, int]) -> dict[int, int]:
        for p, offset in target.items():  # data that expired before it was read cannot be recovered: stop and say so, do not skip it silently
            low, _ = self._consumer.get_watermark_offsets(TopicPartition(self._topic, p), timeout=10)
            if offset < low:
                raise SourceFatal(f"partition {p}: the writer is at offset {offset} but the oldest kept event is {low}: events "
                                  "expired before they were stored. Decide what to do (alert, then set the position past them).")
        self._consumer.assign([TopicPartition(self._topic, p, o) for p, o in target.items()])
        return target

    def read(self, position: str | None, max_events: int) -> Batch:
        wanted = decode_position(position)
        try:
            target = self._resolve(self._partitions(), wanted)
            if self._at != target:
                self._at = self._seek(target)
            messages = self._consumer.consume(num_messages=max_events, timeout=self._poll_timeout_s)
            batch, nxt = Batch(), dict(self._at)
            for m in messages:
                if m.error() is not None:
                    if m.error().code() == KafkaError._PARTITION_EOF:  # only if a deployment still got it switched on: not a failure
                        continue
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
                    batch.dead_letters.append(DeadLetter(f"{p}:{offset}", raw, f"{type(e).__name__}: {e}"[:10_000]))
        except BaseException:
            self._at = None  # the consumer may have moved on without the writer storing it: seek again next time
            raise
        self._at = nxt
        if messages or set(target) - set(wanted):
            # Every partition goes into the stored position, the empty ones too (and a read that found nothing still stores the concrete starting
            # offsets the first time): a partition that is empty today but receives events that expire during downtime must be noticed as a gap.
            batch.next_position = encode_position(nxt)
        return batch

    def lag(self, committed_position: str | None) -> int | None:
        """Events in the topic that are not yet stored: measured from the position the WRITER has committed to its database, not from how far this
        source has read (a batch that was read but failed to store is still lag). None if that cannot be told (nothing committed and no
        starting offset chosen yet, or the topic cannot be read): "unknown", never a false zero."""
        try:
            committed = decode_position(committed_position)
            total = 0
            for p in self._partitions():
                start = committed.get(p, self._initial.get(p))
                if start is None:
                    return None
                _, high = self._consumer.get_watermark_offsets(TopicPartition(self._topic, p), timeout=10)
                total += max(0, high - start)
            return total
        except Exception:
            return None

    def close(self) -> None:
        self._consumer.close()
