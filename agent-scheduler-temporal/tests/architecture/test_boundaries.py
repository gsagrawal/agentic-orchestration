"""The services and their layers may only import what they are meant to.

It reads the imports (not the text) of every module and checks them against a table of what each part
may import. A new import outside the table fails, and the failure names the module and the import. This
is what keeps the folders real boundaries: the session manager does not know the executor, the
executor does not know the session manager, and only the Temporal client touches Temporal on the
manager's side.
"""
import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PACKAGES = ["session_manager", "agent_executor", "tool_service", "shared", "fakes", "testkit", "audit", "audit_writer"]

# (module prefix, internal prefixes it may import, may it import temporalio?). The longest matching prefix wins.
RULES = [
    ("shared", ["shared"], False),
    # --- session manager: handler -> service -> repo, and the Temporal client behind the service's interface
    ("session_manager.handler", ["session_manager.handler", "session_manager.service"], False),
    ("session_manager.service", ["session_manager.service", "session_manager.repo", "shared.agent"], False),
    ("session_manager.repo", ["session_manager.repo", "shared.agent", "shared.tool_catalog"], False),
    ("session_manager.client", ["session_manager.client", "session_manager.service", "shared"], True),
    ("session_manager.main", ["session_manager", "shared"], True),  # wires the layers together
    ("session_manager", ["session_manager"], False),  # the package files themselves
    # --- the executor. It calls the tool service in-process here (a stand-in for an HTTP call) and uses the fakes.
    ("agent_executor", ["agent_executor", "shared", "tool_service", "fakes", "audit"], True),
    ("tool_service", ["tool_service", "shared"], False),
    ("fakes", ["fakes", "shared", "audit"], False),
    # The session log is part of the executor, but it is plain storage code: it knows nothing of Temporal or of the workflow.
    ("agent_executor.session_log", ["agent_executor.session_log", "agent_executor.config", "shared.scrub", "shared.ids"], False),
    # The executor's settings import only the session log's own config.
    ("agent_executor.config", ["agent_executor.session_log.config", "agent_executor.context.config", "audit.kafka_config"], False),
    # The context budget is plain code too: it knows nothing of Temporal or the workflow. It reads the log's entry types and context
    # builder, and (only the builder) the log's interface to store the summaries it makes; the log knows nothing of it.
    ("agent_executor.context", ["agent_executor.context", "agent_executor.session_log.models", "agent_executor.session_log.context",
                                "agent_executor.session_log.store", "shared.scrub"], False),
    ("audit", ["audit", "shared.scrub", "shared.ids"], False),  # the audit pipeline knows nothing of Temporal or the other services
    ("audit_writer", ["audit_writer", "audit"], False),  # the writer reads the event format and nothing of the executor
    ("testkit", PACKAGES, True),  # test support may reach everything
]


def module_name(path: Path) -> str:
    parts = path.relative_to(ROOT).with_suffix("").parts
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def all_modules() -> dict[str, Path]:
    found = {}
    for package in PACKAGES:
        for path in (ROOT / package).rglob("*.py"):
            found[module_name(path)] = path
    return found


MODULES = all_modules()


def imports_of(path: Path) -> tuple[set[str], set[str]]:
    """(internal modules imported, external top-level packages imported) by one file."""
    internal, external = set(), set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            names = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module:
            names = [node.module] + [f"{node.module}.{a.name}" for a in node.names]
        else:
            continue
        for name in names:
            top = name.split(".")[0]
            if top in PACKAGES:
                # "from a.b import c" may name a module (a.b.c) or something inside a.b: take the module if it exists
                internal.add(name if name in MODULES else name.rsplit(".", 1)[0] if "." in name else name)
            else:
                external.add(top)
    return internal, external


def rule_for(module: str):
    best = None
    for prefix, allowed, temporal in RULES:
        if module == prefix or module.startswith(prefix + "."):
            if best is None or len(prefix) > len(best[0]):
                best = (prefix, allowed, temporal)
    return best


def under(module: str, prefix: str) -> bool:
    return module == prefix or module.startswith(prefix + ".")


def test_every_module_has_a_rule():
    assert [m for m in MODULES if rule_for(m) is None] == []


def test_nothing_imports_more_than_its_rule_allows():
    violations = []
    for module, path in sorted(MODULES.items()):
        _, allowed, may_use_temporal = rule_for(module)
        internal, external = imports_of(path)
        for target in sorted(internal):
            if not any(under(target, a) for a in allowed):
                violations.append(f"{module} imports {target}")
        if "temporalio" in external and not may_use_temporal:
            violations.append(f"{module} imports temporalio")
    assert violations == []


def test_the_checker_can_see_the_imports_it_is_meant_to_forbid():
    """A rule table is worthless if the parser misses things. Check it on imports we know exist."""
    client, client_ext = imports_of(MODULES["session_manager.client.temporal_client"])
    assert "shared.contract" in client and "temporalio" in client_ext  # the one place that touches Temporal
    assert not any(under(t, "agent_executor") for t in client)  # and it does not import the executor
    workflow, _ = imports_of(MODULES["agent_executor.workflow"])
    assert "shared.contract" in workflow  # the executor binds its handlers to the same contract
    routes, _ = imports_of(MODULES["session_manager.handler.routes"])
    assert "session_manager.service.manager" in routes
