"""Alembic environment for the session log database. Run from agent-scheduler-temporal/:

    SESSION_LOG_MIGRATE_DSN=postgresql://postgres:dev@localhost:5433/session_log \
        alembic -c agent_executor/session_log/alembic.ini upgrade head
"""
import os

from alembic import context
from sqlalchemy import create_engine


def url() -> str:
    dsn = context.config.get_main_option("sqlalchemy.url") or os.environ.get("SESSION_LOG_MIGRATE_DSN")
    if not dsn:
        raise RuntimeError("SESSION_LOG_MIGRATE_DSN is not set")
    return dsn.replace("postgresql://", "postgresql+psycopg://", 1)


def run() -> None:
    engine = create_engine(url())
    with engine.connect() as connection:
        context.configure(connection=connection, version_table="session_log_alembic_version")
        with context.begin_transaction():
            context.run_migrations()


run()
