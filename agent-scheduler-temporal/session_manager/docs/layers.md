# Session manager: folders and layers

```
session_manager/
  handler/   HTTP in, HTTP out
  service/   the rules
  repo/      where agent definitions come from
  client/    how the service reaches the agent executor (the Temporal client)
  docs/      this folder
  main.py    starts the HTTP server and wires the layers together
```

| Folder | What is in it | May import |
|--------|---------------|------------|
| `handler/` | `routes.py` (FastAPI routes) and `schemas.py` (request bodies, header checks). It turns HTTP into calls on the service, and the service's errors into status codes. It holds no rules. | `service/` |
| `service/` | `manager.py` (admission, quotas, who may act on which session) and `engine.py` (the `SessionEngine` interface, `SessionStatus`, and the errors). | `repo/`, `shared/agent.py` |
| `repo/` | `agent_repo.py` (`AgentRepo`) and `agents.json`. A JSON file stands in for the agent-crud-service. | `shared/agent.py`, `shared/tool_catalog.py` |
| `client/` | `temporal_client.py` (`TemporalClient`). It implements `SessionEngine` on Temporal. It is the only place in the service that imports `temporalio`. | `service/`, `shared/` |

The manager keeps no database of its own. Which sessions exist, who owns them and how many a tenant has
running are asked of Temporal through the client.

`client/` knows the agent executor only through `shared/contract.py`: the names of the workflow and of
what it accepts, and the data that crosses between the two services. It never imports the executor.

These rules are checked by `tests/architecture/test_boundaries.py`, which reads the imports and fails,
naming the import, if a layer reaches further than the table above allows.

To replace Temporal, write another class with the same methods as `SessionEngine`, put it in `client/`,
and change one line in `main.py`. The handler, the service and the repo do not change.
