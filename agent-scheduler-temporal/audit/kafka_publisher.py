"""The audit publisher on Kafka (confluent-kafka, i.e. librdkafka).

`publish` returns only when the broker has acknowledged the event: the producer is idempotent with acks=all, so the
acknowledgement means every in-sync replica has it (and a broker-side min.insync.replicas of 2 or more makes that more than one
copy), and retries cannot reorder or duplicate. Merely handing the message to the client's buffer is NOT enough: a crash or an
outage would then lose an event after the effect it records had happened. A failure raises AuditUnavailable (retry) or, for an
event the broker will never take, AuditRejected.

Events are keyed by tenant and session, so one session's events stay in order within a partition. A background thread serves the
client's delivery reports; any number of threads may call `publish` at once."""
import threading

from confluent_kafka import KafkaError, KafkaException, Producer

from audit.kafka_config import KafkaSettings
from audit.models import AuditEvent
from audit.publisher import AuditRejected, AuditUnavailable

# Errors that are about the event itself, so a retry cannot fix them. A missing topic or a refused login is the deployment's fault, not
# the event's: those stay "unavailable" (retried, and the call is refused with "audit unavailable") until someone fixes the setup.
PERMANENT = {KafkaError.MSG_SIZE_TOO_LARGE, KafkaError.INVALID_MSG_SIZE}


def producer_config(settings: KafkaSettings) -> dict:
    only_errors = str(settings.extra.get("delivery.report.only.error", "false")).strip().lower()
    if only_errors in ("true", "1", "yes"):
        # With it, successful deliveries are never reported, so publish() would wait for an acknowledgement that is never announced and fail
        # every event although Kafka took it.
        raise ValueError("delivery.report.only.error must not be true: the publisher needs the delivery report of every event")
    return {
        "bootstrap.servers": settings.bootstrap,
        "client.id": "agent-executor-audit",
        "enable.idempotence": True,  # implies acks=all, retries, and in-order delivery
        "acks": "all",
        "message.timeout.ms": int(settings.timeout_s * 1000),  # past this the client stops retrying and reports a failure
        "linger.ms": 5,  # a few ms of batching; each publish still waits for its own acknowledgement
        "compression.type": "lz4",
        **settings.extra,
        "delivery.report.only.error": False,  # always: see above
    }


class KafkaAuditPublisher:
    def __init__(self, settings: KafkaSettings, producer=None):
        self._topic = settings.topic
        self._wait_s = settings.timeout_s + 5  # the client reports within timeout_s; this is only a backstop
        self._producer = producer or Producer(producer_config(settings))
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._serve_reports, name="audit-kafka-poller", daemon=True)
        self._poller.start()

    def _serve_reports(self) -> None:
        while not self._stop.is_set():
            self._producer.poll(0.05)

    def publish(self, event: AuditEvent) -> None:
        done = threading.Event()
        outcome: dict = {}

        def on_delivery(err, msg) -> None:
            outcome["err"] = err
            done.set()

        try:
            self._producer.produce(self._topic, value=event.to_json().encode(), key=event.key.encode(),
                                   headers=[("event_id", event.event_id.encode())], on_delivery=on_delivery)
        except BufferError as e:  # the client's local queue is full: the broker is not keeping up
            raise AuditUnavailable("the Kafka producer's queue is full") from e
        except KafkaException as e:
            err = e.args[0] if e.args else None
            if err is not None and err.code() in PERMANENT:  # the client refused it up front (bigger than message.max.bytes): a retry cannot help
                raise AuditRejected(f"the Kafka client refused the event: {err}") from e
            raise AuditUnavailable(f"could not queue the event: {e}") from e
        if not done.wait(self._wait_s):
            raise AuditUnavailable(f"no acknowledgement from Kafka within {self._wait_s:.0f}s")
        err = outcome["err"]
        if err is not None:
            if err.code() in PERMANENT:
                raise AuditRejected(f"Kafka refused the event: {err}")
            raise AuditUnavailable(f"Kafka did not acknowledge the event: {err}")

    def close(self) -> None:
        """Waits for anything still in flight to be acknowledged, then stops."""
        try:
            self._producer.flush(self._wait_s)
        finally:
            self._stop.set()
            self._poller.join(5)
