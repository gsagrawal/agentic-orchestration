"""A throwaway Postgres for the audit writer tests (the server itself is in tests/pg.py)."""
import pytest

from tests import pg

ALEMBIC_INI = pg.ROOT / "audit_writer" / "alembic.ini"
INIT_SQL = pg.ROOT / "docker" / "postgres" / "audit-init.sql"


@pytest.fixture(scope="session")
def audit_roles(pg_admin_dsn):
    pg.run_script(pg_admin_dsn, INIT_SQL)


@pytest.fixture
def audit_db(pg_admin_dsn, audit_roles):
    """A fresh, migrated database. Yields (owner dsn, writer-role dsn, reader-role dsn)."""
    with pg.migrated_database(pg_admin_dsn, ALEMBIC_INI) as (name, owner):
        yield owner, pg.with_user(pg_admin_dsn, "audit_writer", name), pg.with_user(pg_admin_dsn, "audit_reader", name)
