"""The Kafka publisher against a fake producer (no broker needed): what it sends, and how every failure is reported."""
import threading
import time

import pytest
from confluent_kafka import KafkaError, KafkaException

from audit.kafka_config import KafkaSettings, parse_props
from audit.kafka_publisher import KafkaAuditPublisher, producer_config
from audit.models import make_event
from audit.publisher import AuditRejected, AuditUnavailable


def event(n=0, **over):
    fields = dict(event_id=f"s1:{n}:executor.authorize", ts="2026-01-01T00:00:00+00:00", tenant="acme", user="u1", agent_id="a",
                  agent_version=1, session_id="s1", step=n, log_point="executor.authorize", tool="lookup", decision="allowed")
    fields.update(over)
    return make_event(**fields)


class FakeProducer:
    """Delivers (or fails) each message from poll(), as the real client does from its own thread."""

    def __init__(self, mode="ok", code=None):
        self.mode, self.code = mode, code
        self.sent, self._pending, self.flushed = [], [], False
        self._lock = threading.Lock()

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        if self.mode == "buffer_full":
            raise BufferError("queue full")
        if self.mode == "produce_error":
            raise KafkaException(KafkaError(KafkaError._QUEUE_FULL))
        with self._lock:
            self.sent.append({"topic": topic, "value": value, "key": key, "headers": headers})
            self._pending.append(on_delivery)

    def poll(self, timeout=0):
        time.sleep(0.005)
        if self.mode == "silent":
            return
        with self._lock:
            pending, self._pending = self._pending, []
        for cb in pending:
            cb(KafkaError(self.code) if self.mode == "error" else None, None)

    def flush(self, timeout=None):
        self.flushed = True
        self.poll()


def publisher(producer, timeout_s=0.2):
    return KafkaAuditPublisher(KafkaSettings("broker:9092", "audit-events", timeout_s), producer=producer)


def test_the_producer_is_configured_for_acknowledged_in_order_delivery():
    cfg = producer_config(KafkaSettings("b:9092", "t", 7.5, {"security.protocol": "SASL_SSL"}))
    assert cfg["enable.idempotence"] is True and cfg["acks"] == "all"  # an acknowledgement means every in-sync replica has it
    assert cfg["message.timeout.ms"] == 7500 and cfg["security.protocol"] == "SASL_SSL"


def test_an_event_is_sent_keyed_by_tenant_and_session_and_publish_waits_for_the_acknowledgement():
    fake = FakeProducer()
    pub = publisher(fake)
    pub.publish(event(3))
    (sent,) = fake.sent
    assert sent["topic"] == "audit-events" and sent["key"] == b"acme/s1" and sent["headers"] == [("event_id", b"s1:3:executor.authorize")]
    assert sent["value"] == event(3).to_json().encode()
    pub.close()


def test_publish_does_not_return_before_the_broker_has_acknowledged():
    class Slow(FakeProducer):
        def poll(self, timeout=0):  # the acknowledgement comes 0.3 s late
            time.sleep(0.005)
            with self._lock:
                pending = list(self._pending) if getattr(self, "_t0", None) and time.time() - self._t0 > 0.3 else []
                if pending:
                    self._pending = []
            for cb in pending:
                cb(None, None)

        def produce(self, *a, **k):
            self._t0 = time.time()
            super().produce(*a, **k)

    pub = publisher(Slow(), timeout_s=5)
    start = time.time()
    pub.publish(event())
    assert time.time() - start >= 0.3
    pub.close()


def test_no_acknowledgement_in_time_is_unavailable_not_success():
    pub = publisher(FakeProducer("silent"), timeout_s=0.1)
    pub._wait_s = 0.2  # keep the test quick
    with pytest.raises(AuditUnavailable, match="no acknowledgement"):
        pub.publish(event())
    pub._producer.mode = "ok"
    pub.close()


@pytest.mark.parametrize("code", [KafkaError._MSG_TIMED_OUT, KafkaError.NOT_ENOUGH_REPLICAS, KafkaError._ALL_BROKERS_DOWN,
                                  KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError.TOPIC_AUTHORIZATION_FAILED])
def test_a_delivery_failure_is_unavailable_and_so_is_retried(code):
    pub = publisher(FakeProducer("error", code))
    with pytest.raises(AuditUnavailable):
        pub.publish(event())
    pub.close()


@pytest.mark.parametrize("code", [KafkaError.MSG_SIZE_TOO_LARGE, KafkaError.INVALID_MSG_SIZE])
def test_an_event_the_broker_will_never_take_is_rejected_for_good(code):
    pub = publisher(FakeProducer("error", code))
    with pytest.raises(AuditRejected):
        pub.publish(event())
    pub.close()


@pytest.mark.parametrize("mode", ["buffer_full", "produce_error"])
def test_a_full_queue_or_a_client_error_is_unavailable(mode):
    pub = publisher(FakeProducer(mode))
    with pytest.raises(AuditUnavailable):
        pub.publish(event())
    pub.close()


def test_many_threads_can_publish_at_once_and_each_gets_its_own_answer():
    fake = FakeProducer()
    pub = publisher(fake, timeout_s=5)
    errors = []

    def go(base):
        try:
            for n in range(20):
                pub.publish(event(base + n))
        except Exception as e:  # pragma: no cover
            errors.append(e)

    threads = [threading.Thread(target=go, args=(i * 100,)) for i in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert errors == [] and len(fake.sent) == 160
    pub.close()


def test_close_flushes_what_is_in_flight_and_stops_the_poller():
    fake = FakeProducer()
    pub = publisher(fake)
    pub.close()
    assert fake.flushed and not pub._poller.is_alive()


def test_settings_come_from_the_environment(monkeypatch):
    for name in ("AUDIT_KAFKA_BOOTSTRAP", "AUDIT_KAFKA_TOPIC", "AUDIT_KAFKA_TIMEOUT_S", "AUDIT_KAFKA_PROPS"):
        monkeypatch.delenv(name, raising=False)
    assert KafkaSettings.from_env() is None
    monkeypatch.setenv("AUDIT_KAFKA_BOOTSTRAP", "k1:9092,k2:9092")
    monkeypatch.setenv("AUDIT_KAFKA_PROPS", "security.protocol=SASL_SSL; sasl.username = bob ;")
    s = KafkaSettings.from_env()
    assert (s.bootstrap, s.topic, s.timeout_s) == ("k1:9092,k2:9092", "audit-events", 10.0)
    assert s.extra == {"security.protocol": "SASL_SSL", "sasl.username": "bob"}
    monkeypatch.setenv("AUDIT_KAFKA_TIMEOUT_S", "0")
    with pytest.raises(ValueError):
        KafkaSettings.from_env()
    with pytest.raises(ValueError):
        parse_props("not-a-pair")


def test_a_setting_that_hides_delivery_reports_is_refused_and_reports_are_always_requested():
    with pytest.raises(ValueError, match="delivery.report.only.error"):
        producer_config(KafkaSettings("b:9092", "t", 5, {"delivery.report.only.error": "true"}))
    assert producer_config(KafkaSettings("b:9092", "t", 5, {"delivery.report.only.error": "false"}))["delivery.report.only.error"] is False
    assert producer_config(KafkaSettings("b:9092", "t", 5))["delivery.report.only.error"] is False


def test_an_event_the_client_refuses_up_front_for_its_size_is_rejected_for_good():
    class Refusing(FakeProducer):
        def produce(self, *a, **k):
            raise KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE))  # raised by produce() itself, before anything is queued

    pub = publisher(Refusing())
    with pytest.raises(AuditRejected):
        pub.publish(event())
    pub.close()
