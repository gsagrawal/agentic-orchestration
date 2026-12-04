"""Create the audit topic if it does not exist:  python -m audit.kafka_setup [--partitions 6] [--replication 1]

The brokers have topic auto-creation switched off, so a typo in a topic name fails loudly instead of creating a new, empty topic.
For a real cluster use --replication 3 --min-insync-replicas 2: with acks=all that is what makes an acknowledgement mean
"on more than one machine"."""
import argparse

from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from audit.kafka_config import KafkaSettings

WEEK_MS = 7 * 24 * 3600 * 1000  # the stream only needs to outlive the writer's lag; the archive (later) keeps the long term


class TopicSettingsMismatch(Exception):
    """The topic exists, but not with the settings that make the audit stream safe. Carries what is wrong."""


def ensure_topic(settings: KafkaSettings, partitions: int, replication: int, min_insync: int, retention_ms: int = WEEK_MS, admin=None) -> bool:
    """Returns True if it created the topic, False if it already existed with settings at least as safe as asked for. Raises
    TopicSettingsMismatch if it exists with weaker ones (fewer replicas, a lower min.insync.replicas, shorter retention, a size limit on
    retention, or compaction, which deletes events): `create` would otherwise report success and leave an acknowledgement meaning less than the deployment thinks."""
    admin = admin or AdminClient({"bootstrap.servers": settings.bootstrap, **settings.extra})
    topic = NewTopic(settings.topic, num_partitions=partitions, replication_factor=replication,
                     config={"min.insync.replicas": str(min_insync), "retention.ms": str(retention_ms), "retention.bytes": "-1", "cleanup.policy": "delete"})
    (future,) = admin.create_topics([topic], operation_timeout=30).values()
    try:
        future.result(timeout=60)
        return True
    except Exception as e:
        if "TOPIC_ALREADY_EXISTS" not in str(e):
            raise
    problems = existing_topic_problems(admin, settings.topic, replication, min_insync, retention_ms)
    if problems:
        raise TopicSettingsMismatch(f"topic {settings.topic} exists but: " + "; ".join(problems))
    return False


def verify_topic_for_audit(settings: KafkaSettings, admin=None) -> None:
    """The check a running process makes of the topic it is about to use: only what must never be true of an audit topic, whatever the deployment's
    replication is: compaction (it deletes events), a size cap on retention (it deletes unread events inside the time window), and retention under
    a day. Raises TopicSettingsMismatch on a definite finding. If the broker cannot be asked (it is down, or the topic is missing) it says nothing:
    publishing fails closed by itself in that case, and a start-up check must not make a worker's start depend on the broker being up."""
    try:
        admin = admin or AdminClient({"bootstrap.servers": settings.bootstrap, **settings.extra})
        (config_future,) = admin.describe_configs([ConfigResource(ConfigResource.Type.TOPIC, settings.topic)]).values()
        config = {name: entry.value for name, entry in config_future.result(timeout=10).items()}
    except Exception:
        return
    problems = []
    if "compact" in (config.get("cleanup.policy") or "delete"):
        problems.append(f"cleanup.policy is {config.get('cleanup.policy')!r}: compaction deletes acknowledged events")
    if int(config.get("retention.bytes") or -1) >= 0:
        problems.append(f"retention.bytes is {config.get('retention.bytes')}: a size cap deletes events the writer has not read")
    retention = int(config.get("retention.ms") or 0)
    if 0 <= retention < 24 * 3600 * 1000:
        problems.append(f"retention.ms is {retention}, under a day: events could expire before the writer reads them")
    if problems:
        raise TopicSettingsMismatch(f"topic {settings.topic} is not safe for the audit stream: " + "; ".join(problems))


def existing_topic_problems(admin, topic: str, replication: int, min_insync: int, retention_ms: int) -> list[str]:
    """What is weaker on an existing topic than the settings asked for (empty: nothing)."""
    problems = []
    resource = ConfigResource(ConfigResource.Type.TOPIC, topic)
    (config_future,) = admin.describe_configs([resource]).values()
    config = {name: entry.value for name, entry in config_future.result(timeout=60).items()}
    have_isr = int(config.get("min.insync.replicas") or 1)
    if have_isr < min_insync:
        problems.append(f"min.insync.replicas is {have_isr}, wanted at least {min_insync}")
    have_retention = int(config.get("retention.ms") or 0)
    if retention_ms == -1:  # "keep for ever" was asked for: anything finite would let events expire
        if have_retention != -1:
            problems.append(f"retention.ms is {have_retention}, wanted -1 (keep for ever)")
    elif 0 <= have_retention < retention_ms:  # -1 (keep for ever) is longer than any finite request, which is fine
        problems.append(f"retention.ms is {have_retention}, wanted at least {retention_ms}")
    have_bytes = int(config.get("retention.bytes") or -1)
    if have_bytes >= 0:  # a size cap deletes the oldest segments when it is reached, however much of the time window is left
        problems.append(f"retention.bytes is {have_bytes}, wanted -1 (no size limit): a size cap can delete events the writer has not read, inside the time window")
    if "compact" in (config.get("cleanup.policy") or "delete"):
        problems.append(f"cleanup.policy is {config.get('cleanup.policy')!r}: compaction deletes events, wanted 'delete'")
    meta = admin.list_topics(topic=topic, timeout=30).topics[topic]
    fewest = min((len(p.replicas) for p in meta.partitions.values()), default=0)
    if fewest < replication:
        problems.append(f"a partition has {fewest} replica(s), wanted {replication} (the replication factor cannot be changed by configuration)")
    return problems


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--partitions", type=int, default=6)
    p.add_argument("--replication", type=int, default=1)
    p.add_argument("--min-insync-replicas", type=int, default=1)
    args = p.parse_args()
    settings = KafkaSettings.from_env()
    if settings is None:
        raise SystemExit("AUDIT_KAFKA_BOOTSTRAP is not set")
    try:
        created = ensure_topic(settings, args.partitions, args.replication, args.min_insync_replicas)
    except TopicSettingsMismatch as e:
        raise SystemExit(f"{e}")
    print(f"topic {settings.topic}: {'created' if created else 'already exists, with settings at least as safe as asked for'}")
