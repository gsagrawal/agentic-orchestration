"""The executor's own settings, read from its environment."""
import base64
import os

import pytest

from agent_executor.config import ExecutorSettings


def clear(monkeypatch):
    for name in ("SESSION_LOG_DSN", "SESSION_LOG_RETENTION_DSN", "SESSION_LOG_KEY", "SESSION_LOG_CONFIG"):
        monkeypatch.delenv(name, raising=False)


def test_nothing_set_means_no_session_log(monkeypatch):
    clear(monkeypatch)
    settings = ExecutorSettings()
    assert settings.session_log_dsn is None and settings.session_log_retention_dsn is None
    with pytest.raises(ValueError, match="not set"):
        settings.session_log_key_bytes()


def test_the_executor_reads_its_own_variables_and_ignores_other_services(monkeypatch):
    clear(monkeypatch)
    monkeypatch.setenv("SESSION_LOG_DSN", "postgresql://app@localhost/db")
    monkeypatch.setenv("AUDIT_FAKE_FILE", "/tmp/not-ours")  # another service's variable in the same environment
    key = os.urandom(32)
    monkeypatch.setenv("SESSION_LOG_KEY", base64.b64encode(key).decode())
    settings = ExecutorSettings()
    assert settings.session_log_dsn == "postgresql://app@localhost/db" and settings.session_log_key_bytes() == key
    assert "hunter" not in repr(ExecutorSettings(session_log_key="hunter2"))  # a secret does not show up in a printout


@pytest.mark.parametrize("value", [base64.b64encode(b"short").decode(), "not base64 !!", ""])
def test_a_missing_or_malformed_key_is_refused(monkeypatch, value):
    clear(monkeypatch)
    monkeypatch.setenv("SESSION_LOG_KEY", value)
    with pytest.raises(ValueError):
        ExecutorSettings().session_log_key_bytes()


def test_the_audit_settings_are_the_executors_own(monkeypatch):
    for name in ("AUDIT_FAKE_FILE", "AUDIT_REQUIRED", "AUDIT_KAFKA_BOOTSTRAP", "AUDIT_KAFKA_TOPIC", "AUDIT_KAFKA_TIMEOUT_S", "AUDIT_KAFKA_PROPS"):
        monkeypatch.delenv(name, raising=False)
    assert ExecutorSettings().audit_kafka() is None and ExecutorSettings().audit_required is False
    monkeypatch.setenv("AUDIT_KAFKA_BOOTSTRAP", "k1:9092")
    monkeypatch.setenv("AUDIT_KAFKA_PROPS", "security.protocol=SASL_SSL; sasl.username = bob")
    monkeypatch.setenv("AUDIT_REQUIRED", "1")
    settings = ExecutorSettings()
    kafka = settings.audit_kafka()
    assert (kafka.bootstrap, kafka.topic, kafka.timeout_s) == ("k1:9092", "audit-events", 10.0)
    assert kafka.extra == {"security.protocol": "SASL_SSL", "sasl.username": "bob"} and settings.audit_required is True
    monkeypatch.setenv("AUDIT_KAFKA_TIMEOUT_S", "0")
    with pytest.raises(ValueError):
        ExecutorSettings()


def test_the_kafka_timeout_cannot_exceed_what_the_audit_activity_waits_for(monkeypatch):
    for name in ("AUDIT_KAFKA_BOOTSTRAP", "AUDIT_KAFKA_TIMEOUT_S"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AUDIT_KAFKA_TIMEOUT_S", "15")
    assert ExecutorSettings().audit_kafka_timeout_s == 15
    monkeypatch.setenv("AUDIT_KAFKA_TIMEOUT_S", "16")
    with pytest.raises(ValueError):
        ExecutorSettings()
