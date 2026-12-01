"""Alembic environment for the audit database. Run from agent-scheduler-temporal/:

    AUDIT_MIGRATE_DSN=postgresql://postgres:dev@localhost:5434/audit \
        alembic -c audit_writer/alembic.ini upgrade head
"""
import os

from alembic import context
from sqlalchemy import create_engine


def url() -> str:
    dsn = context.config.get_main_option("sqlalchemy.url") or os.environ.get("AUDIT_MIGRATE_DSN")
    if not dsn:
        raise RuntimeError("AUDIT_MIGRATE_DSN is not set")
    return dsn.replace("postgresql://", "postgresql+psycopg://", 1)


def run() -> None:
    engine = create_engine(url())
    with engine.connect() as connection:
        context.configure(connection=connection, version_table="audit_alembic_version")
        with context.begin_transaction():
            context.run_migrations()


run()
