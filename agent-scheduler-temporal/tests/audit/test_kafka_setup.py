"""Topic setup: an existing topic is checked, not just reported as existing."""
from types import SimpleNamespace

import pytest

from audit.kafka_config import KafkaSettings
from audit.kafka_setup import TopicSettingsMismatch, ensure_topic

SETTINGS = KafkaSettings("b:9092", "audit-events")


class Done:
    def __init__(self, value=None, error=None):
        self.value, self.error = value, error

    def result(self, timeout=None):
        if self.error:
            raise self.error
        return self.value


class FakeAdmin:
    def __init__(self, exists=True, config=None, replicas=(3, 3, 3)):
        self.exists = exists
        self.config = config or {"min.insync.replicas": "2", "retention.ms": "604800000", "cleanup.policy": "delete"}
        self.replicas = replicas

    def create_topics(self, topics, operation_timeout=None):
        err = Exception("KafkaError{code=TOPIC_ALREADY_EXISTS}") if self.exists else None
        return {topics[0].topic: Done(error=err)}

    def describe_configs(self, resources):
        return {resources[0]: Done({k: SimpleNamespace(value=v) for k, v in self.config.items()})}

    def list_topics(self, topic=None, timeout=None):
        parts = {i: SimpleNamespace(replicas=list(range(n))) for i, n in enumerate(self.replicas)}
        return SimpleNamespace(topics={topic: SimpleNamespace(partitions=parts)})


def run(admin):
    return ensure_topic(SETTINGS, partitions=3, replication=3, min_insync=2, admin=admin)


def test_a_new_topic_is_created():
    assert run(FakeAdmin(exists=False)) is True


def test_an_existing_topic_with_the_settings_asked_for_is_fine():
    assert run(FakeAdmin()) is False


def test_an_existing_topic_that_is_safer_than_asked_is_fine():
    admin = FakeAdmin(config={"min.insync.replicas": "3", "retention.ms": "-1", "cleanup.policy": "delete"}, replicas=(3, 3, 5))
    assert run(admin) is False  # a higher min.insync.replicas, keep-for-ever retention and more replicas are all at least as safe


@pytest.mark.parametrize("config,replicas,fragment", [
    ({"min.insync.replicas": "1", "retention.ms": "604800000", "cleanup.policy": "delete"}, (3, 3), "min.insync.replicas is 1"),
    ({"min.insync.replicas": "2", "retention.ms": "3600000", "cleanup.policy": "delete"}, (3, 3), "retention.ms is 3600000"),
    ({"min.insync.replicas": "2", "retention.ms": "604800000", "cleanup.policy": "compact"}, (3, 3), "compaction deletes events"),
    ({"min.insync.replicas": "2", "retention.ms": "604800000", "retention.bytes": "1073741824", "cleanup.policy": "delete"}, (3, 3), "retention.bytes is 1073741824"),
    ({"min.insync.replicas": "2", "retention.ms": "604800000", "cleanup.policy": "delete"}, (3, 1, 3), "1 replica"),
])
def test_an_existing_topic_with_weaker_settings_is_an_error_not_a_quiet_success(config, replicas, fragment):
    with pytest.raises(TopicSettingsMismatch, match="exists but") as e:
        run(FakeAdmin(config=config, replicas=replicas))
    assert fragment in str(e.value)


def test_a_failure_that_is_not_already_exists_is_raised():
    class Broken(FakeAdmin):
        def create_topics(self, topics, operation_timeout=None):
            return {topics[0].topic: Done(error=RuntimeError("no broker available"))}

    with pytest.raises(RuntimeError, match="no broker"):
        run(Broken())


def test_a_new_topic_is_created_with_no_size_limit_on_retention():
    created = []

    class Recording(FakeAdmin):
        def create_topics(self, topics, operation_timeout=None):
            created.append(topics[0].config)
            return super().create_topics(topics, operation_timeout)

    run(Recording(exists=False))
    assert created[0]["retention.bytes"] == "-1" and created[0]["cleanup.policy"] == "delete"


def test_a_request_for_unlimited_retention_is_not_met_by_a_finite_one():
    with pytest.raises(TopicSettingsMismatch, match="wanted -1 .keep for ever"):
        ensure_topic(SETTINGS, partitions=3, replication=3, min_insync=2, retention_ms=-1, admin=FakeAdmin())  # the topic has 7 days
    unlimited = FakeAdmin(config={"min.insync.replicas": "2", "retention.ms": "-1", "cleanup.policy": "delete"})
    assert ensure_topic(SETTINGS, partitions=3, replication=3, min_insync=2, retention_ms=-1, admin=unlimited) is False


def test_a_running_process_refuses_a_topic_that_would_delete_acknowledged_events():
    from audit.kafka_setup import verify_topic_for_audit

    bad = {"cleanup.policy": "compact", "retention.bytes": "1000000", "retention.ms": "60000", "min.insync.replicas": "1"}
    with pytest.raises(TopicSettingsMismatch) as e:
        verify_topic_for_audit(SETTINGS, admin=FakeAdmin(config=bad))
    assert "compaction" in str(e.value) and "size cap" in str(e.value) and "under a day" in str(e.value)
    verify_topic_for_audit(SETTINGS, admin=FakeAdmin(config={"cleanup.policy": "delete", "retention.ms": "604800000", "min.insync.replicas": "1"}))  # fine


def test_the_startup_check_stays_quiet_when_the_broker_cannot_be_asked():
    from audit.kafka_setup import verify_topic_for_audit

    class Down(FakeAdmin):
        def describe_configs(self, resources):
            raise RuntimeError("no broker available")

    verify_topic_for_audit(SETTINGS, admin=Down())  # no exception: publishing fails closed on its own, and a worker's start does not depend on Kafka
