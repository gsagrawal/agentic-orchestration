"""The agent executor's own settings, read from its environment.

The executor is a service of its own: it reads its own variables here and shares no configuration module with the other services
(the session manager, the tool service). The session log's tunables (retention, threshold) are in its own TOML file, see
agent_executor/session_log/config.py; this file holds the connection strings and secrets, which never go in a file.

    SESSION_LOG_DSN            Postgres connection string of the session log's app role (unset: a local SQLite file stands in, for a laptop and the tests)
    SESSION_LOG_REQUIRED       1: a worker without SESSION_LOG_DSN refuses to start (the setting for a real deployment)
    SESSION_LOG_RETENTION_DSN  Postgres connection string of the retention role (the purge job only)
    SESSION_LOG_KEY            base64 of 32 random bytes (MVP shared encryption key; required when SESSION_LOG_DSN is set)
    SESSION_LOG_CONFIG         path of the session log's TOML file (default: the one next to the code)
    CONTEXT_CONFIG             path of the context budget's TOML file (default: the one next to the code)
    AUDIT_FAKE_FILE            publish audit events to this JSON-lines file (the file fake); unset: no audit publisher
    AUDIT_REQUIRED             1: a worker without an audit publisher refuses to start (the setting for a real deployment)
    AUDIT_KAFKA_BOOTSTRAP      publish audit events to this Kafka instead (setting both this and AUDIT_FAKE_FILE is refused)
    AUDIT_KAFKA_TOPIC          topic name (default audit-events)
    AUDIT_KAFKA_TIMEOUT_S      how long one event may take to be acknowledged before the publish fails (default 10)
    AUDIT_KAFKA_PROPS          extra librdkafka settings as key=value pairs separated by ';' (TLS, SASL); credentials stay in the environment
"""
import base64
import binascii
from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from audit.kafka_config import DEFAULT_TOPIC, KafkaSettings, parse_props
from agent_executor.context.config import DEFAULT_PATH as DEFAULT_CONTEXT_PATH
from agent_executor.session_log.config import DEFAULT_PATH


class ExecutorSettings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore", frozen=True)  # other services' variables in the same environment are not ours

    session_log_dsn: str | None = None
    session_log_required: bool = False
    session_log_retention_dsn: str | None = None
    session_log_key: SecretStr | None = None
    session_log_config: Path = DEFAULT_PATH
    context_config: Path = DEFAULT_CONTEXT_PATH
    audit_fake_file: Path | None = None
    audit_required: bool = False
    audit_kafka_bootstrap: str | None = None
    audit_kafka_topic: str = DEFAULT_TOPIC
    # At most 15: the audit activity gives up waiting for a publish after 20 s (agent_executor/activities.py), and the publisher waits this long
    # plus a 5 s backstop. A larger value would let the activity give up before Kafka has reported, and retry an event that was acknowledged.
    audit_kafka_timeout_s: float = Field(default=10.0, gt=0, le=15)
    audit_kafka_props: str = ""

    def audit_kafka(self) -> KafkaSettings | None:
        """The Kafka settings for the audit publisher, or None when AUDIT_KAFKA_BOOTSTRAP is not set."""
        if not self.audit_kafka_bootstrap:
            return None
        return KafkaSettings(self.audit_kafka_bootstrap, self.audit_kafka_topic, self.audit_kafka_timeout_s, parse_props(self.audit_kafka_props))

    def session_log_key_bytes(self) -> bytes:
        """The 32-byte key. Raises if it is missing or malformed, so a worker with a session log but no key refuses to start."""
        if self.session_log_key is None:
            raise ValueError("SESSION_LOG_KEY is not set (base64 of 32 random bytes)")
        try:
            key = base64.b64decode(self.session_log_key.get_secret_value(), validate=True)
        except (binascii.Error, ValueError) as e:
            raise ValueError("SESSION_LOG_KEY is not valid base64") from e
        if len(key) != 32:
            raise ValueError("SESSION_LOG_KEY must be 32 bytes (base64 of 32 random bytes)")
        return key
