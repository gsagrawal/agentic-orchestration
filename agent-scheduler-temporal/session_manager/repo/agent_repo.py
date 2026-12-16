"""The agent repository: agent versions, read from a JSON file. FAKED agent-crud-service.

The file lists tool names and grants; the metadata for each tool (type, idempotent flag,
timeout, grant) comes from the shared tool catalog, so adding a tool is a data change.
"""
import json
from pathlib import Path

from shared.agent import AgentVersion
from shared.tool_catalog import TOOL_CATALOG

DEFAULT_PATH = Path(__file__).with_name("agents.json")


class UnknownAgent(Exception):
    """No such agent or version in the store."""


class AgentRepo:
    """Where the session manager gets agent definitions from. FAKED: a JSON file stands in for the
    agent-crud-service. The service layer depends on this class, not on the file."""

    def __init__(self, path: Path = DEFAULT_PATH):
        self._path = path

    def get(self, agent_id: str, version: int) -> AgentVersion:
        try:
            data = json.loads(self._path.read_text())[agent_id][str(version)]
        except KeyError:
            raise UnknownAgent(f"{agent_id} version {version}") from None
        # Timers are only passed when the file sets them, so the defaults live in one place (shared/agent.py).
        timers = {k: data[k] for k in ("wait_expiry_s", "active_limit_s") if k in data}
        return AgentVersion(
            agent_id=agent_id,
            version=version,
            tools=[TOOL_CATALOG[name] for name in data["tools"]],
            grants=data["grants"],
            step_cap=data["step_cap"],
            script=data["script"],
            model=data.get("model", "default"),
            loop=data.get("loop", False),
            **timers,
        )


def load_agent(agent_id: str, version: int, path: Path = DEFAULT_PATH) -> AgentVersion:
    """Shortcut for tests and scripts that just want an agent from a file."""
    return AgentRepo(path).get(agent_id, version)
