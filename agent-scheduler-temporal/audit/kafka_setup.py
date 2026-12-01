"""Create the audit topic if it does not exist:  python -m audit.kafka_setup [--partitions 6] [--replication 1]

The brokers have topic auto-creation switched off, so a typo in a topic name fails loudly instead of creating a new, empty topic.
For a real cluster use --replication 3 --min-insync-replicas 2: with acks=all that is what makes an acknowledgement mean
"on more than one machine"."""
import argparse

from confluent_kafka.admin import AdminClient, NewTopic

from audit.kafka_config import KafkaSettings

WEEK_MS = 7 * 24 * 3600 * 1000  # the stream only needs to outlive the writer's lag; the archive (later) keeps the long term


def ensure_topic(settings: KafkaSettings, partitions: int, replication: int, min_insync: int, retention_ms: int = WEEK_MS) -> bool:
    """Returns True if it created the topic, False if it already existed."""
    admin = AdminClient({"bootstrap.servers": settings.bootstrap, **settings.extra})
    topic = NewTopic(settings.topic, num_partitions=partitions, replication_factor=replication,
                     config={"min.insync.replicas": str(min_insync), "retention.ms": str(retention_ms), "cleanup.policy": "delete"})
    (future,) = admin.create_topics([topic], operation_timeout=30).values()
    try:
        future.result(timeout=60)
        return True
    except Exception as e:
        if "TOPIC_ALREADY_EXISTS" in str(e):
            return False
        raise


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--partitions", type=int, default=6)
    p.add_argument("--replication", type=int, default=1)
    p.add_argument("--min-insync-replicas", type=int, default=1)
    args = p.parse_args()
    settings = KafkaSettings.from_env()
    if settings is None:
        raise SystemExit("AUDIT_KAFKA_BOOTSTRAP is not set")
    created = ensure_topic(settings, args.partitions, args.replication, args.min_insync_replicas)
    print(f"topic {settings.topic}: {'created' if created else 'already exists'}")
