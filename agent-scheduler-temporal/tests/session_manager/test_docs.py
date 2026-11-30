"""The session manager's docs stay in step with its code."""
import json

from scripts.export_openapi import OUTPUT, openapi_text
from session_manager.handler.routes import create_app

DOCS = OUTPUT.parent


def test_the_committed_openapi_file_is_what_the_code_produces():
    assert OUTPUT.read_text() == openapi_text(), "run: python3 -m scripts.export_openapi"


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
