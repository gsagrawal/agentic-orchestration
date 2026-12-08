import pytest
from temporalio.testing import WorkflowEnvironment

from session_manager.client.temporal_client import register_search_attributes


@pytest.fixture(autouse=True)
def session_logs(monkeypatch):
    """Remembers every in-memory session log a test creates, so that a test can read a session's conversation back."""
    from agent_executor.session_log.memory import InMemorySessionLog
    from tests import helpers

    helpers.LOGS.clear()
    real_init = InMemorySessionLog.__init__

    def tracking_init(self, *a, **k):
        real_init(self, *a, **k)
        helpers.LOGS.append(self)

    monkeypatch.setattr(InMemorySessionLog, "__init__", tracking_init)
    yield
    helpers.LOGS.clear()


@pytest.fixture
async def env():
    """Temporal test environment with time skipping.

    One server per test, on purpose: a session left running by one test (e.g. a quota test that
    starts sessions with no worker) would stall time skipping in every test after it."""
    e = await WorkflowEnvironment.start_time_skipping()
    yield e
    await e.shutdown()


@pytest.fixture(scope="session")
async def dev_env():
    """Temporal dev server (integration tests; separate OS processes connect to it)."""
    e = await WorkflowEnvironment.start_local()
    await register_search_attributes(e.client)  # the manager keeps its state in these
    yield e
    await e.shutdown()


@pytest.fixture
def workers(dev_env, tmp_path):
    from testkit.harness import WorkerProcesses

    from agent_executor.session_log.sqlite import SqliteSessionLog
    from tests import helpers

    w = WorkerProcesses(dev_env.client.service_client.config.target_host, tmp_path)
    helpers.LOGS.append(SqliteSessionLog(str(tmp_path / "session_log.db")))  # the file the worker processes share
    yield w
    w.cleanup()


@pytest.fixture(scope="session")
def pg_admin_dsn():
    """A superuser connection string for a throwaway Postgres (see tests/pg.py)."""
    from tests import pg

    with pg.server() as dsn:
        yield dsn


@pytest.fixture(scope="session")
def kafka_bootstrap():
    """A Kafka to test against: TEST_KAFKA_BOOTSTRAP, for example localhost:9094 from `make kafka-start`. Skipped without one."""
    import os

    bootstrap = os.environ.get("TEST_KAFKA_BOOTSTRAP")
    if not bootstrap:
        from tests.pg import skip_or_fail

        skip_or_fail("no Kafka: set TEST_KAFKA_BOOTSTRAP (for example localhost:9094 after `make kafka-start`)")
    return bootstrap
