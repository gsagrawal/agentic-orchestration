"""A throwaway Postgres for the session log tests (the server itself is in tests/pg.py)."""
import pytest

from tests import pg

ALEMBIC_INI = pg.ROOT / "agent_executor" / "session_log" / "alembic.ini"
INIT_SQL = pg.ROOT / "docker" / "postgres" / "session-log-init.sql"


@pytest.fixture(scope="session")
def pg_roles(pg_admin_dsn):
    """The cluster-wide roles, made by the same script the Docker image runs."""
    pg.run_script(pg_admin_dsn, INIT_SQL)


@pytest.fixture
def pg_db(pg_admin_dsn, pg_roles):
    """A fresh, migrated database. Yields (owner dsn, app-role dsn, retention-role dsn)."""
    with pg.migrated_database(pg_admin_dsn, ALEMBIC_INI) as (name, owner):
        yield owner, pg.with_user(pg_admin_dsn, "session_log_app", name), pg.with_user(pg_admin_dsn, "session_log_retention", name)
