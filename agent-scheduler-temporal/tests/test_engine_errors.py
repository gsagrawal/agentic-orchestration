"""How TemporalEngine.start classifies a failure, with a stub client (no server)."""
import asyncio

import pytest
from temporalio.service import RPCError, RPCStatusCode

from agent_scheduler_temporal.agent_store import load_agent
from agent_scheduler_temporal.engine import StartOutcomeUnknown
from agent_scheduler_temporal.temporal_engine import TemporalEngine


class StubClient:
    def __init__(self, start_error=None, count_error=None):
        self.start_error, self.count_error = start_error, count_error
        self.started = []

    async def start_workflow(self, *args, **kwargs):
        if self.start_error:
            raise self.start_error
        self.started.append(kwargs["id"])

    async def count_workflows(self, query):
        if self.count_error:
            raise self.count_error

        class Count:  # visible straight away
            count = 1

        return Count()


def rpc(status):
    return RPCError("boom", status, b"")


async def start(client):
    await TemporalEngine(client).start("acme-1", "acme", "u1", load_agent("asker", 1), "hi")


@pytest.mark.parametrize("status", [RPCStatusCode.DEADLINE_EXCEEDED, RPCStatusCode.UNAVAILABLE, RPCStatusCode.CANCELLED, RPCStatusCode.UNKNOWN, RPCStatusCode.INTERNAL])
async def test_a_failure_that_may_have_reached_the_server_is_an_unknown_outcome(status):
    with pytest.raises(StartOutcomeUnknown) as e:
        await start(StubClient(start_error=rpc(status)))
    assert e.value.session_id == "acme-1"


@pytest.mark.parametrize("status", [RPCStatusCode.INVALID_ARGUMENT, RPCStatusCode.PERMISSION_DENIED, RPCStatusCode.NOT_FOUND])
async def test_a_failure_that_cannot_have_started_anything_is_a_plain_error(status):
    with pytest.raises(RPCError):
        await start(StubClient(start_error=rpc(status)))


async def test_a_timeout_is_an_unknown_outcome():
    with pytest.raises(StartOutcomeUnknown):
        await start(StubClient(start_error=asyncio.TimeoutError()))


async def test_a_failure_after_the_server_started_the_session_does_not_make_start_fail():
    client = StubClient(count_error=rpc(RPCStatusCode.UNAVAILABLE))  # only the visibility wait fails
    await start(client)  # does not raise: the session is started
    assert client.started == ["acme-1"]
