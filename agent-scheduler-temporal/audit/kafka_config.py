"""Kafka settings from the environment, shared by the publisher (executor) and the topic setup.

    AUDIT_KAFKA_BOOTSTRAP   broker list, for example localhost:9094 (setting it selects Kafka)
    AUDIT_KAFKA_TOPIC       topic name (default audit-events)
    AUDIT_KAFKA_TIMEOUT_S   how long one event may take to be acknowledged before the publish fails (default 10)
    AUDIT_KAFKA_PROPS       extra librdkafka settings as key=value pairs separated by ';', for TLS and SASL, for example
                            security.protocol=SASL_SSL;sasl.mechanism=PLAIN;sasl.username=...;sasl.password=...
                            (credentials stay in the environment, never in a file in the repository)
"""
import os
from dataclasses import dataclass, field

DEFAULT_TOPIC = "audit-events"


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap: str
    topic: str = DEFAULT_TOPIC
    timeout_s: float = 10.0
    extra: dict = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> "KafkaSettings | None":
        """None when AUDIT_KAFKA_BOOTSTRAP is not set."""
        bootstrap = os.environ.get("AUDIT_KAFKA_BOOTSTRAP")
        if not bootstrap:
            return None
        timeout = float(os.environ.get("AUDIT_KAFKA_TIMEOUT_S", "10"))
        if timeout <= 0:
            raise ValueError("AUDIT_KAFKA_TIMEOUT_S must be positive")
        return cls(bootstrap, os.environ.get("AUDIT_KAFKA_TOPIC", DEFAULT_TOPIC), timeout, parse_props(os.environ.get("AUDIT_KAFKA_PROPS", "")))


def parse_props(text: str) -> dict:
    props = {}
    for pair in filter(None, (p.strip() for p in text.split(";"))):
        key, sep, value = pair.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"AUDIT_KAFKA_PROPS: {pair!r} is not key=value")
        props[key.strip()] = value.strip()
    return props
