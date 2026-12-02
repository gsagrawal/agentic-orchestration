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
