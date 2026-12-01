"""The session manager's docs stay in step with its code."""
import json
from pathlib import Path

from session_manager.handler.routes import create_app

DOCS = Path(__file__).resolve().parents[2] / "session_manager" / "docs"


def openapi_text() -> str:
    return json.dumps(create_app(manager=None).openapi())  # building the routes does not use the manager


def test_every_route_is_described_in_the_api_guide():
    guide = (DOCS / "api.md").read_text()
    spec = json.loads(openapi_text())
    missing = [
        f"{method.upper()} {path}"
        for path, operations in spec["paths"].items()
        for method in operations
        if f"{method.upper()} {path}" not in guide
    ]
    assert missing == []


def test_the_api_guide_names_no_route_that_does_not_exist():
    guide = (DOCS / "api.md").read_text()
    spec = json.loads(openapi_text())
    real = {f"{method.upper()} {path}" for path, ops in spec["paths"].items() for method in ops}
    listed = {cell for line in guide.splitlines() if line.startswith("| `") for cell in [line.split("`")[1].split(" `{")[0]]}
    assert listed <= real, sorted(listed - real)
