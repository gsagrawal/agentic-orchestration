"""The Kafka publisher and source against a REAL broker. Skipped unless TEST_KAFKA_BOOTSTRAP is set (`make kafka-start`, then
`TEST_KAFKA_BOOTSTRAP=localhost:9094 make test-kafka`). The fake-client tests next to this one cover the logic without a broker; these
check the real client's behaviour: acknowledgements, ordering, resuming, and an unreachable broker."""
import threading
import time
import uuid

import pytest
from confluent_kafka import Producer

from audit.kafka_config import KafkaSettings
from audit.kafka_publisher import KafkaAuditPublisher
from audit.kafka_setup import ensure_topic
from audit.models import make_event
from audit.publisher import AuditUnavailable
from audit_writer.kafka_source import KafkaSource, decode_position
from audit_writer.store import PostgresAuditStore
from audit_writer.writer import AuditWriter


def event(n, session="s1", tenant="acme"):
    return make_event(event_id=f"{session}:{n}:executor.authorize", ts=f"2026-01-01T10:{(n // 60) % 60:02d}:{n % 60:02d}+00:00", tenant=tenant,
                      user="u1", agent_id="a", agent_version=1, session_id=session, step=n, log_point="executor.authorize", tool="lookup",
                      decision="allowed")


@pytest.fixture
def settings(kafka_bootstrap):
    s = KafkaSettings(kafka_bootstrap, f"audit-test-{uuid.uuid4().hex[:10]}", 10.0)
    assert ensure_topic(s, partitions=3, replication=1, min_insync=1) is True
    assert ensure_topic(s, partitions=3, replication=1, min_insync=1) is False  # idempotent
    return s


def read_all(settings, expected, timeout=30.0):
    """(events, final position, dead letters) read from the beginning until `expected` events have come."""
    src, events, dead, position = KafkaSource(settings), [], [], None
    try:
        deadline = time.time() + timeout
        while len(events) < expected and time.time() < deadline:
            batch = src.read(position, 100)
            events += batch.events
            dead += batch.dead_letters
            position = batch.next_position or position
    finally:
        src.close()
    return events, position, dead


def test_published_events_are_read_back_in_order_per_session(settings):
    pub = KafkaAuditPublisher(settings)
    try:
        for n in range(10):
            pub.publish(event(n, session="a"))
            pub.publish(event(n, session="b"))
    finally:
        pub.close()
    events, position, _ = read_all(settings, 20)
    assert len(events) == 20
    for session in ("a", "b"):  # one session lives in one partition, so its order is kept
        assert [e.step for e in events if e.session_id == session] == list(range(10))
    assert sum(decode_position(position).values()) == 20


def test_many_threads_publishing_at_once_all_get_acknowledged(settings):
    pub = KafkaAuditPublisher(settings)
    errors = []

    def go(worker):
        try:
            for n in range(25):
                pub.publish(event(n, session=f"w{worker}"))
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=go, args=(w,)) for w in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    pub.close()
    assert errors == []
    assert len(read_all(settings, 200)[0]) == 200


def test_an_unreachable_broker_makes_publish_fail_within_the_timeout_not_hang():
    pub = KafkaAuditPublisher(KafkaSettings("127.0.0.1:1", "audit-events", 2.0))  # nothing listens there
    start = time.time()
    try:
        with pytest.raises(AuditUnavailable):
            pub.publish(event(0))
    finally:
        pub.close()
    assert time.time() - start < 15


def test_a_topic_that_does_not_exist_is_unavailable_and_nothing_is_auto_created(kafka_bootstrap):
    s = KafkaSettings(kafka_bootstrap, f"audit-missing-{uuid.uuid4().hex[:8]}", 3.0)
    pub = KafkaAuditPublisher(s)
    try:
        with pytest.raises(AuditUnavailable):
            pub.publish(event(0))
    finally:
        pub.close()


def test_the_source_resumes_from_a_stored_position_and_keeps_unreadable_messages_aside(settings):
    pub = KafkaAuditPublisher(settings)
    for n in range(4):
        pub.publish(event(n))
    pub.close()
    raw = Producer({"bootstrap.servers": settings.bootstrap})
    raw.produce(settings.topic, value=b"garbage", key=b"acme/s1")
    raw.flush(10)
    events, position, first_dead = read_all(settings, 4)
    assert [e.step for e in events] == [0, 1, 2, 3]
    pub = KafkaAuditPublisher(settings)
    pub.publish(event(4))
    pub.close()
    src = KafkaSource(settings)
    try:
        deadline, got, dead = time.time() + 30, [], []
        while not got and time.time() < deadline:
            batch = src.read(position, 100)
            got, dead = got + batch.events, dead + batch.dead_letters
            position = batch.next_position or position
    finally:
        src.close()
    assert [e.step for e in got] == [4]  # the new event
    assert len(first_dead) + len(dead) == 1  # and the garbage record was set aside exactly once, across both reads, not dropped


def test_through_the_writer_into_postgres_with_a_duplicate_and_a_restart(settings, audit_db):
    owner, writer_dsn, _ = audit_db
    pub = KafkaAuditPublisher(settings)
    for n in range(5):
        pub.publish(event(n))
    pub.publish(event(2))  # at-least-once: the stream carries a duplicate
    pub.close()

    def drain(expected_reads):
        store = PostgresAuditStore(writer_dsn)
        writer = AuditWriter(KafkaSource(settings, poll_timeout_s=1.0), store, batch_size=3)
        deadline, read = time.time() + 30, 0
        while read < expected_reads and time.time() < deadline:
            read += writer.run_once()
        writer._source.close()
        verified = store.verify_chain("acme")
        store.close()
        return verified

    assert drain(6) == []
    import psycopg

    with psycopg.connect(owner) as conn:
        assert conn.execute("SELECT count(*) FROM audit_events").fetchone()[0] == 5  # the duplicate was not stored twice
    pub = KafkaAuditPublisher(settings)
    pub.publish(event(5))
    pub.close()
    assert drain(1) == []  # a new process continues from the stored position
    with psycopg.connect(owner) as conn:
        assert conn.execute("SELECT count(*) FROM audit_events").fetchone()[0] == 6
