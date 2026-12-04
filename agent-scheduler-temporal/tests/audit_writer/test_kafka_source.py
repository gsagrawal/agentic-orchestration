"""The Kafka source against a fake consumer (no broker needed): positions, seeking, dead letters, expired data."""
from types import SimpleNamespace

import pytest
from confluent_kafka import OFFSET_BEGINNING, KafkaError

from audit.kafka_config import KafkaSettings
from audit.models import make_event
from audit_writer.kafka_source import KafkaSource, decode_position, encode_position
from audit_writer.sources import SourceError, SourceFatal

TOPIC = "audit-events"


def event(n, session="s1"):
    return make_event(event_id=f"{session}:{n}:executor.authorize", ts=f"2026-01-01T00:00:{n % 60:02d}+00:00", tenant="acme", user="u1",
                      agent_id="a", agent_version=1, session_id=session, step=n, log_point="executor.authorize", tool="lookup",
                      decision="allowed")


class Msg:
    def __init__(self, partition, offset, value, error=None):
        self._p, self._o, self._v, self._e = partition, offset, value, error

    def partition(self): return self._p
    def offset(self): return self._o
    def value(self): return self._v
    def error(self): return self._e


class FakeConsumer:
    """A topic as {partition: [value bytes, ...]}; `low` is each partition's oldest kept offset."""

    def __init__(self, data, low=None):
        self.data, self.low = data, low or {}
        self.pos, self.assigns, self.closed, self.fail_next_consume = {}, 0, False, False

    def list_topics(self, topic, timeout=None):
        if topic not in (TOPIC,):
            return SimpleNamespace(topics={})
        return SimpleNamespace(topics={topic: SimpleNamespace(partitions={p: None for p in self.data}, error=None)})

    def assign(self, tps):
        self.assigns += 1
        self.pos = {tp.partition: (self.low.get(tp.partition, 0) if tp.offset == OFFSET_BEGINNING else tp.offset) for tp in tps}

    def get_watermark_offsets(self, tp, timeout=None):
        return self.low.get(tp.partition, 0), len(self.data[tp.partition])

    def consume(self, num_messages, timeout=None):
        if self.fail_next_consume:
            self.fail_next_consume = False
            self.pos = {p: o + 1 for p, o in self.pos.items()}  # the client moved on before the error surfaced
            return [Msg(0, 0, None, KafkaError(KafkaError._TRANSPORT))]
        out = []
        for p in sorted(self.pos):
            while self.pos[p] < len(self.data[p]) and len(out) < num_messages:
                out.append(Msg(p, self.pos[p], self.data[p][self.pos[p]]))
                self.pos[p] += 1
        return out

    def close(self):
        self.closed = True


def source(data, **kw):
    consumer = FakeConsumer(data, **kw)
    return KafkaSource(KafkaSettings("b:9092", TOPIC), consumer=consumer), consumer


def values(*events):
    return [e.to_json().encode() for e in events]


def test_the_first_read_starts_at_the_beginning_of_every_partition_and_gives_a_position():
    src, _ = source({0: values(event(0), event(1)), 1: values(event(2, "s2"))})
    batch = src.read(None, 10)
    assert sorted(e.event_id for e in batch.events) == ["s1:0:executor.authorize", "s1:1:executor.authorize", "s2:2:executor.authorize"]
    assert decode_position(batch.next_position) == {0: 2, 1: 1} and src.source_id == "kafka:audit-events"
    assert sorted(batch.positions) == ["0:0", "0:1", "1:0"]  # where each event came from, for dead letters


def test_it_continues_from_the_position_without_seeking_again():
    src, consumer = source({0: values(*[event(n) for n in range(5)])})
    first = src.read(None, 2)
    second = src.read(first.next_position, 10)
    assert [e.step for e in first.events] == [0, 1] and [e.step for e in second.events] == [2, 3, 4]
    assert consumer.assigns == 1  # the consumer was already at the position the writer asked for
    assert src.read(second.next_position, 10).next_position is None  # nothing new: the position stays


def test_after_a_failed_write_the_same_events_are_read_again():
    src, consumer = source({0: values(*[event(n) for n in range(4)])})
    first = src.read(None, 3)  # the writer's database write fails: it asks for the SAME position again
    again = src.read(None, 3)
    assert [e.step for e in again.events] == [0, 1, 2] and again.next_position == first.next_position
    assert consumer.assigns == 2  # it had to seek back


def test_a_restart_resumes_from_the_stored_position():
    data = {0: values(*[event(n) for n in range(4)])}
    stored = encode_position({0: 3})
    src, _ = source(data)  # a new process: the consumer knows nothing
    assert [e.step for e in src.read(stored, 10).events] == [3]


def test_unreadable_messages_become_dead_letters_with_their_place():
    src, _ = source({0: [b"not json", event(1).to_json().encode(), b'{"event_id": "x"}', b"\xff\xfe"]})
    batch = src.read(None, 10)
    assert [e.step for e in batch.events] == [1]
    assert [d.position for d in batch.dead_letters] == ["0:0", "0:2", "0:3"] and all(d.error for d in batch.dead_letters)
    assert decode_position(batch.next_position) == {0: 4}  # they are passed over, not retried forever


def test_a_consume_error_stops_the_batch_and_forces_a_seek_next_time():
    src, consumer = source({0: values(*[event(n) for n in range(3)])})
    consumer.fail_next_consume = True
    with pytest.raises(SourceError, match="Kafka error"):
        src.read(None, 10)
    batch = src.read(None, 10)  # the client had skipped ahead; the source seeks back to where the writer is
    assert [e.step for e in batch.events] == [0, 1, 2]


def test_events_that_expired_before_they_were_stored_are_reported_not_skipped():
    src, _ = source({0: values(*[event(n) for n in range(10)])}, low={0: 5})
    with pytest.raises(SourceFatal, match="expired"):  # fatal: the writer stops and a person decides, it does not skip them
        src.read(encode_position({0: 2}), 10)  # the writer is at 2 but Kafka only has 5 and later


def test_a_new_partition_is_read_from_its_beginning():
    src, consumer = source({0: values(event(0))})
    first = src.read(None, 10)
    consumer.data[1] = values(event(5, "s2"))  # the topic gained a partition
    second = src.read(first.next_position, 10)
    assert [e.step for e in second.events] == [5] and decode_position(second.next_position) == {0: 1, 1: 1}


def test_an_unknown_topic_is_an_error():
    consumer = FakeConsumer({0: []})
    with pytest.raises(SourceError, match="not available"):
        KafkaSource(KafkaSettings("b:9092", "no-such-topic"), consumer=consumer).read(None, 1)


def test_lag_is_measured_from_what_the_writer_committed_and_close_closes_the_client():
    src, consumer = source({0: values(*[event(n) for n in range(5)]), 1: values(event(9, "s2"))})
    batch = src.read(None, 2)  # read 2 of the 6
    assert src.lag(batch.next_position) == 4  # the writer stored them: 4 left
    assert src.lag(None) == 6  # the write FAILED, nothing is committed: all 6 are still behind (not a false 4, and never 0)
    src.close()
    assert consumer.closed


def test_the_lag_is_unknown_not_zero_when_it_cannot_be_measured():
    fresh, _ = source({0: values(event(0))})
    assert fresh.lag(None) is None  # nothing committed and no starting offset chosen yet
    broken, consumer = source({0: values(event(0))})
    consumer.list_topics = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("broker down"))
    assert broken.lag(encode_position({0: 0})) is None


def test_positions_round_trip():
    assert decode_position(encode_position({1: 5, 0: 3})) == {0: 3, 1: 5} and decode_position(None) == {}


def test_events_that_expired_mid_run_fail_the_read_instead_of_being_skipped():
    src, consumer = source({0: values(*[event(n) for n in range(5)])})
    first = src.read(None, 2)

    def expired(num_messages, timeout=None):  # retention removed what the writer had not read; the client reports it (auto.offset.reset=error)
        return [Msg(0, 0, None, KafkaError(KafkaError._AUTO_OFFSET_RESET))]

    consumer.consume = expired
    with pytest.raises(SourceFatal, match="expired"):
        src.read(first.next_position, 10)


def test_absurdly_nested_json_in_a_kafka_message_is_a_dead_letter_not_a_stuck_writer():
    src, _ = source({0: [event(0).to_json().encode(), b"[" * 100_000, event(1).to_json().encode()]})
    batch = src.read(None, 10)
    assert [e.step for e in batch.events] == [0, 1] and len(batch.dead_letters) == 1


def test_the_consumer_is_configured_to_fail_rather_than_skip_forward():
    from audit_writer.kafka_source import consumer_config

    assert consumer_config(KafkaSettings("b:9092", TOPIC))["auto.offset.reset"] == "error"


def test_extra_consumer_properties_cannot_switch_the_safety_settings_back():
    from audit_writer.kafka_source import consumer_config

    cfg = consumer_config(KafkaSettings("b:9092", TOPIC, 10, {"auto.offset.reset": "earliest", "enable.auto.commit": "true", "security.protocol": "SASL_SSL"}))
    assert cfg["auto.offset.reset"] == "error" and cfg["enable.auto.commit"] is False and cfg["security.protocol"] == "SASL_SSL"  # TLS and SASL still pass


def test_events_that_expire_before_the_first_checkpoint_are_detected_when_the_first_write_fails():
    src, consumer = source({0: values(*[event(n) for n in range(5)])})
    first = src.read(None, 10)  # the writer fails to store this batch, so it has nothing to remember
    assert first.next_position is not None
    consumer.low = {0: 5}  # retention removes everything the writer had not stored
    with pytest.raises(SourceFatal, match="expired"):  # asking again for the same start must find it gone, not quietly start at the oldest now
        src.read(None, 10)


def test_an_empty_partition_is_part_of_the_stored_position_so_a_later_gap_there_is_noticed():
    src, consumer = source({0: values(event(0)), 1: []})
    batch = src.read(None, 10)
    assert decode_position(batch.next_position) == {0: 1, 1: 0}  # partition 1 is empty today, and is still recorded
    consumer.data[1] = values(*[event(n, "s2") for n in range(3)])  # it gets events while the writer is down...
    consumer.low = {1: 3}  # ...and they expire
    fresh, _ = source(consumer.data, low={1: 3})  # a restarted writer, reading from the stored position
    with pytest.raises(SourceFatal, match="expired"):
        fresh.read(batch.next_position, 10)


def test_a_first_read_of_an_empty_topic_still_stores_the_starting_offsets():
    src, _ = source({0: [], 1: []})
    batch = src.read(None, 10)
    assert len(batch) == 0 and decode_position(batch.next_position) == {0: 0, 1: 0}
    assert src.read(batch.next_position, 10).next_position is None  # and then it is quiet


def test_partition_eof_notices_cannot_be_switched_on_by_extra_properties_and_are_not_failures():
    from audit_writer.kafka_source import consumer_config

    assert consumer_config(KafkaSettings("b:9092", TOPIC, 10, {"enable.partition.eof": "true"}))["enable.partition.eof"] is False
    src, consumer = source({0: values(event(0), event(1))})
    real = consumer.consume

    def with_eof(num_messages, timeout=None):  # a client that still sends one: it must not fail the read or lose the batch
        return [Msg(0, 2, None, KafkaError(KafkaError._PARTITION_EOF))] + real(num_messages, timeout)

    consumer.consume = with_eof
    assert [e.step for e in src.read(None, 10).events] == [0, 1]
