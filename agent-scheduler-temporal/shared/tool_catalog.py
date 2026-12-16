"""The tool catalog: what each tool is. FAKED, a stand-in for the tool metadata a real agent-crud-service
and tool registry would hold.

Tool metadata is data, not code: adding a tool means adding a line here. Both sides read it: the session
manager's agent repo builds an agent's tool list from it, and the tool service uses it to decide how to
treat a call (for example whether a retry may run the tool again). Neither imports the other.
"""
from shared.agent import ToolSpec

TOOL_CATALOG: dict[str, ToolSpec] = {
    "lookup": ToolSpec("lookup", "api", idempotent=True, timeout_s=10, grant="read"),
    "set_value": ToolSpec("set_value", "api", idempotent=True, timeout_s=10, grant="write"),
    "send_email": ToolSpec("send_email", "api", idempotent=False, timeout_s=10, grant="email"),
    "run_code": ToolSpec("run_code", "code", idempotent=False, timeout_s=30, grant="code"),
    # Run by the executor itself, not the tool service: it reads an earlier result of the same session back from the session log
    # (see agent_executor/context/stub.py). An agent that holds it gets old, large results replaced by short stubs.
    "read_result": ToolSpec("read_result", "api", idempotent=True, timeout_s=10, grant="read"),
}
