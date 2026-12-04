"""A real session through the executor, the file stream, the writer and Postgres."""
import uuid

from temporalio.worker import Worker

from agent_executor.activities import Activities
from agent_executor.workflow import AgentSession
from audit_writer.sources import FileSource
from audit_writer.store import PostgresAuditStore
from audit_writer.writer import AuditWriter
from fakes.audit_publisher import FileAuditPublisher
from fakes.sandbox import FakeSandboxController
from shared.contract import TASK_QUEUE, SessionInput
from tests.agent_executor.test_workflow import agent, tool
from tests.helpers import outcome
from tool_service.service import ToolService


async def test_every_tool_call_of_a_session_ends_up_in_the_database_with_an_intact_chain(env, audit_db, tmp_path):
    owner, writer_dsn, reader_dsn = audit_db
    sink = FileAuditPublisher(str(tmp_path / "audit.jsonl"))
    session_id = f"s-{uuid.uuid4().hex[:8]}"
    acts = Activities(ToolService(str(tmp_path / "t.db")), FakeSandboxController(str(tmp_path / "s.db")), audit=sink)
    script = [tool("lookup", q="a"), tool("send_email", to="x"), tool("run_code", cmd="ls"), {"do": "finish"}]
    async with Worker(env.client, task_queue=TASK_QUEUE + session_id, workflows=[AgentSession], activities=acts.all):
        handle = await env.client.start_workflow(
            AgentSession.run, SessionInput(session_id, "acme", agent(script, grants=("read", "code")), "hi", user="alice"),
            id=session_id, task_queue=TASK_QUEUE + session_id)
        assert (await outcome(handle)).status == "finished"

    store = PostgresAuditStore(writer_dsn)
    writer = AuditWriter(FileSource(sink.path), store)
    while writer.run_once():
        pass
    reader = PostgresAuditStore(reader_dsn)
    try:
        stored = reader.query("acme")
        assert [(e.step, e.tool, e.decision, e.user, e.agent_id, e.session_id) for e in stored] == [
            (0, "lookup", "allowed", "alice", "a", session_id), (1, "send_email", "denied", "alice", "a", session_id),
            (2, "run_code", "allowed", "alice", "a", session_id)]
        assert stored == sink.read_all()  # what was published is what was stored, nothing more or less
        assert store.verify_chain("acme") == []
    finally:
        reader.close()
        store.close()
