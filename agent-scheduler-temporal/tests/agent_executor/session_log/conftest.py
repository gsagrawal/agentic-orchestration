"""A throwaway Postgres for the session log tests.

TEST_POSTGRES_ADMIN_DSN (a superuser connection string, for example the Docker one from `make db-start`) is used if
set. Otherwise a temporary cluster is started from the Postgres binaries on the machine, and removed afterwards.
Without either, the tests that need Postgres are skipped.
"""
import glob
import os
import shutil
import socket
import subprocess
import tempfile
import uuid
from pathlib import Path

import psycopg
import pytest
from alembic import command
from alembic.config import Config

ROOT = Path(__file__).resolve().parents[3]
INIT_SQL = ROOT / "docker" / "postgres" / "session-log-init.sql"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _as_postgres(cmd: list[str]) -> list[str]:
    return ["su", "postgres", "-s", "/bin/bash", "-c", " ".join(cmd)] if os.geteuid() == 0 else cmd  # postgres refuses root


@pytest.fixture(scope="session")
def pg_admin_dsn():
    if os.environ.get("TEST_POSTGRES_ADMIN_DSN"):
        yield os.environ["TEST_POSTGRES_ADMIN_DSN"]
        return
    bins = sorted(glob.glob("/usr/lib/postgresql/*/bin"))
    if not bins:
        pytest.skip("no Postgres available (set TEST_POSTGRES_ADMIN_DSN or install it)")
    bin_dir, port = bins[-1], _free_port()
    work = Path(tempfile.mkdtemp(prefix="pgtest-"))
    work.chmod(0o755)
    if os.geteuid() == 0:
        shutil.chown(work, "postgres", "postgres")
    data = work / "data"
    run = lambda cmd: subprocess.run(_as_postgres(cmd), check=True, capture_output=True, text=True)
    run([f"{bin_dir}/initdb", "-D", str(data), "-A", "trust", "-U", "postgres"])
    run([f"{bin_dir}/pg_ctl", "-D", str(data), "-w", "-l", str(work / "log"),
         "-o", f"'-p {port} -k {work} -c listen_addresses=127.0.0.1'", "start"])
    try:
        yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run(_as_postgres([f"{bin_dir}/pg_ctl", "-D", str(data), "-m", "immediate", "stop"]), capture_output=True)
        shutil.rmtree(work, ignore_errors=True)


@pytest.fixture(scope="session")
def pg_roles(pg_admin_dsn):
    """The cluster-wide roles, made by the same script the Docker image runs."""
    script = "\n".join(l for l in INIT_SQL.read_text().splitlines() if not l.startswith("--"))
    with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)


def with_user(dsn: str, user: str, dbname: str) -> str:
    base = dsn.split("@", 1)[1].split("/", 1)[0]
    return f"postgresql://{user}@{base}/{dbname}"


@pytest.fixture
def pg_db(pg_admin_dsn, pg_roles):
    """A fresh, migrated database. Yields (owner dsn, app-role dsn, retention-role dsn)."""
    name = f"t_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    owner = with_user(pg_admin_dsn, "postgres", name)
    cfg = Config(str(ROOT / "agent_executor" / "session_log" / "alembic.ini"))
    cfg.set_main_option("sqlalchemy.url", owner)
    command.upgrade(cfg, "head")
    yield owner, with_user(pg_admin_dsn, "session_log_app", name), with_user(pg_admin_dsn, "session_log_retention", name)
    with psycopg.connect(pg_admin_dsn, autocommit=True) as conn:
        conn.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
