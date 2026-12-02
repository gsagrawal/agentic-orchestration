"""Builds the session log (and the purge job) from the executor's settings."""
from agent_executor.config import ExecutorSettings
from agent_executor.session_log.blobs import LocalBlobStore
from agent_executor.session_log.config import SessionLogConfig
from agent_executor.session_log.crypto import Cipher, SharedKeyProvider
from agent_executor.session_log.postgres import PostgresSessionLog, SessionLogPurger


async def open_session_log(settings: ExecutorSettings) -> PostgresSessionLog | None:
    """None when SESSION_LOG_DSN is not set. Raises if the key is missing or malformed."""
    if not settings.session_log_dsn:
        return None
    cipher = Cipher(SharedKeyProvider(settings.session_log_key_bytes()))
    config = SessionLogConfig.load(settings.session_log_config)
    return await PostgresSessionLog.open(settings.session_log_dsn, cipher, LocalBlobStore(config.blob_dir), config)


async def open_purger(settings: ExecutorSettings) -> SessionLogPurger:
    if not settings.session_log_retention_dsn:
        raise RuntimeError("SESSION_LOG_RETENTION_DSN is not set")
    config = SessionLogConfig.load(settings.session_log_config)
    return await SessionLogPurger.open(settings.session_log_retention_dsn, LocalBlobStore(config.blob_dir), config)
