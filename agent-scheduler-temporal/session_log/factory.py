"""Builds the session log from the environment, for the executor and the purge job.

    SESSION_LOG_DSN            Postgres connection string of the app role (unset: the executor runs without a session log)
    SESSION_LOG_RETENTION_DSN  Postgres connection string of the retention role (the purge job only)
    SESSION_LOG_KEY            base64 of 32 random bytes (MVP shared encryption key)
"""
import os

from session_log.blobs import LocalBlobStore
from session_log.config import DEFAULT_PATH, load_config
from session_log.crypto import Cipher, SharedKeyProvider
from session_log.postgres import PostgresSessionLog, SessionLogPurger


def session_log_from_env(config_path=DEFAULT_PATH) -> PostgresSessionLog | None:
    dsn = os.environ.get("SESSION_LOG_DSN")
    if not dsn:
        return None
    config = load_config(config_path)
    return PostgresSessionLog(dsn, Cipher(SharedKeyProvider.from_env()), LocalBlobStore(config.blob_dir), config)


def purger_from_env(config_path=DEFAULT_PATH) -> SessionLogPurger:
    dsn = os.environ.get("SESSION_LOG_RETENTION_DSN")
    if not dsn:
        raise RuntimeError("SESSION_LOG_RETENTION_DSN is not set")
    config = load_config(config_path)
    return SessionLogPurger(dsn, LocalBlobStore(config.blob_dir), config)
