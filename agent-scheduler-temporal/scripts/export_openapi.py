"""Write the session manager's OpenAPI description to session_manager/docs/openapi.json.

    python3 -m scripts.export_openapi

The file is generated from the code, so it cannot drift. A test fails if the committed file is out of date:
run this command to refresh it.
"""
import json
from pathlib import Path

from session_manager.handler.routes import create_app

OUTPUT = Path(__file__).resolve().parent.parent / "session_manager" / "docs" / "openapi.json"


def openapi_text() -> str:
    app = create_app(manager=None)  # building the routes does not use the manager
    return json.dumps(app.openapi(), indent=2, sort_keys=True) + "\n"


if __name__ == "__main__":
    OUTPUT.write_text(openapi_text())
    print(f"wrote {OUTPUT}")
