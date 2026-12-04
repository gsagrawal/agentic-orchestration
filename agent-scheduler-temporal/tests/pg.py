"""Helpers for tests that need a real Postgres: a throwaway server, the roles a Docker init script creates, and the
migrations of one service. Used by the session log and audit writer tests.

TEST_POSTGRES_ADMIN_DSN (a superuser connection string, for example the Docker one from `make db-start`) is used if set.
Otherwise a temporary cluster is started from the Postgres binaries on the machine and removed afterwards."""
import glob
import os
import shlex
import shutil
import socket
import subprocess
import tempfile
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit, urlunsplit

import psycopg
import pytest
from alembic import command
from alembic.config import Config

ROOT = Path(__file__).resolve().parents[1]


def skip_or_fail(reason: str):
    """Skip the test, unless TESTS_NO_SKIP is set (as `make test-kafka` does): then a missing prerequisite is a failure, so a green run
    cannot hide a test that did not run."""
    if os.environ.get("TESTS_NO_SKIP"):
        pytest.fail(reason)
    pytest.skip(reason)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _as_postgres(cmd: list[str]) -> list[str]:
    # postgres refuses root. shlex.join keeps each argument whole through the extra shell that `su -c` runs.
    return ["su", "postgres", "-s", "/bin/bash", "-c", shlex.join(cmd)] if os.geteuid() == 0 else cmd


@contextmanager
def server():
    """Yields a superuser DSN, or skips the test if there is no Postgres to be had."""
    if os.environ.get("TEST_POSTGRES_ADMIN_DSN"):
        yield os.environ["TEST_POSTGRES_ADMIN_DSN"]
        return
    bins = sorted(glob.glob("/usr/lib/postgresql/*/bin"))
    if not bins:
        skip_or_fail("no Postgres available (set TEST_POSTGRES_ADMIN_DSN or install it)")
    bin_dir, port = bins[-1], _free_port()
    work = Path(tempfile.mkdtemp(prefix="pgtest-"))
    work.chmod(0o755)
    if os.geteuid() == 0:
        shutil.chown(work, "postgres", "postgres")
    data = work / "data"
    run = lambda cmd: subprocess.run(_as_postgres(cmd), check=True, capture_output=True, text=True)
    run([f"{bin_dir}/initdb", "-D", str(data), "-A", "trust", "-U", "postgres"])
    run([f"{bin_dir}/pg_ctl", "-D", str(data), "-w", "-l", str(work / "log"),
         "-o", f"-p {port} -k {work} -c listen_addresses=127.0.0.1", "start"])  # no quotes of our own: pg_ctl puts the value in a shell command
    try:
        yield f"postgresql://postgres@127.0.0.1:{port}/postgres"
    finally:
        subprocess.run(_as_postgres([f"{bin_dir}/pg_ctl", "-D", str(data), "-m", "immediate", "stop"]), capture_output=True)
        shutil.rmtree(work, ignore_errors=True)


def run_script(admin_dsn: str, path: Path) -> None:
    """Runs a plain SQL script (what a Docker init script does): comment lines are dropped, statements split on ';'."""
    script = "\n".join(l for l in path.read_text().splitlines() if not l.startswith("--"))
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        for statement in script.split(";"):
            if statement.strip():
                try:
                    conn.execute(statement)
                except psycopg.errors.DuplicateObject:  # the role is there already (a Docker database ran this script when it was created)
                    pass


ADMIN_ONLY_OPTIONS = {"user", "password", "passfile", "service", "sslpassword", "sslkey", "sslcert"}


def with_database(dsn: str, dbname: str) -> str:
    """The same connection string (user, password, host, options) pointed at another database. Needs the URL form of a DSN."""
    parts = urlsplit(dsn)
    if parts.scheme not in ("postgresql", "postgres"):
        raise ValueError("TEST_POSTGRES_ADMIN_DSN must be a URL: postgresql://user:password@host:port/dbname")
    return urlunsplit(parts._replace(path=f"/{dbname}"))


def with_user(dsn: str, user: str, dbname: str) -> str:
    """A connection string for a service's own role. Its password, if the server wants one, comes from TEST_PG_PASSWORD_<ROLE> (for example
    TEST_PG_PASSWORD_AUDIT_WRITER); with none set the connection has no password, which is right for the throwaway trust-authenticated cluster.
    The administrator's password is never reused: the roles have their own."""
    parts = urlsplit(dsn)
    host_port = parts.netloc.rsplit("@", 1)[-1]
    # Connection options stay (port=, sslmode=, connect_timeout=...) so the role reaches the same server; anything that is the administrator's
    # own credential or login does not.
    # The segments stay exactly as they were written: decoding and re-encoding would turn a space into "+" (which libpq does not decode) or a "+" into a space.
    keep = [seg for seg in parts.query.split("&") if seg and unquote(seg.partition("=")[0]) not in ADMIN_ONLY_OPTIONS]
    password = os.environ.get(f"TEST_PG_PASSWORD_{user.upper()}")
    login = f"{user}:{quote(password, safe='')}" if password else user
    return urlunsplit(("postgresql", f"{login}@{host_port}", f"/{dbname}", "&".join(keep), ""))


@contextmanager
def migrated_database(admin_dsn: str, alembic_ini: Path):
    """A fresh database with a service's migrations applied. Yields (database name, owner dsn)."""
    name = f"t_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    owner = with_database(admin_dsn, name)  # the administrator's own credentials: an external server may need a password
    cfg = Config(str(alembic_ini))
    cfg.set_main_option("sqlalchemy.url", owner.replace("%", "%%"))  # Alembic reads this option as a format string: a literal % is doubled
    command.upgrade(cfg, "head")
    try:
        yield name, owner
    finally:
        with psycopg.connect(admin_dsn, autocommit=True) as conn:
            conn.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
