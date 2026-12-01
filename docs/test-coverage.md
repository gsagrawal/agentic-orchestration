# Test coverage

What the tests prove, by property. Paths are under `agent-scheduler-temporal/`.

```
make test               # unit tests, Temporal test environment with time skipping (~80 s)
make test-integration   # real processes: kill -9, SIGTERM, zombies, chaos, HTTP server (~4 min)
```

| Property | Tests |
|----------|-------|
| Fencing: a lower attempt is rejected, and a late zombie cannot save a result | `tests/tool_service/test_tool_service.py` |
| Fencing: a frozen worker that wakes after another worker finished is rejected and causes no second effect | `tests/agent_executor/test_crash.py::test_a_frozen_worker_...` |
| Fencing, further: a worker frozen after the check and before its effect gives exactly one effect, no duplicate (it lands late) | `tests/agent_executor/test_crash.py::test_a_worker_frozen_after_the_fence_check_...` |
| Crash recovery: `kill -9` at four points (before the marker, before the effect, after the effect, after the result), for idempotent and non-idempotent tools; and `kill -9` from outside during a call | `tests/agent_executor/test_crash.py` |
| "Outcome unknown" reaches the model and the call is not repeated; with no marker, the call runs | `tests/agent_executor/test_crash.py`, `tests/tool_service/test_tool_service.py` |
| Graceful stop: SIGTERM during a tool call lets the call finish (one attempt, status ok, clean exit). A call longer than the grace period is cancelled and still not duplicated. | `tests/agent_executor/test_crash.py::test_sigterm_...` |
| Humans: reply or reject is an update and is refused at once if not the open step (409). A duplicate is refused. The first of reply and reject wins. Ended is 410, no worker is 503. Tenant and user checks. A message during a tool call. Stop. The agent version stays pinned. | `tests/session_manager/test_api.py` |
| Quota: tenants are isolated. Concurrent starts cannot squeeze past it. A slot is freed after finish, stop, expiry and failure. A tenant id that could change the query is refused (422). | `tests/session_manager/test_api.py` |
| A start that fails in an unclear way (lost response, timeout, cancelled request): the session still counts and can still be reached. Errors are sorted correctly (checked with a stub client). | `tests/session_manager/test_api.py`, `tests/session_manager/test_temporal_client_errors.py` |
| Active-run limit: enforced inside the workflow (sandbox stopped, waits capped, deadline kept across continue-as-new). The backstop is set longer and ends a session that nothing runs. | `tests/agent_executor/test_limits.py`, `tests/session_manager/test_api.py` |
| Timers and caps: the poison script and the step cap, the waiting timer, waiting holds no worker, a multi-day wait works with the defaults, continue-as-new | `tests/agent_executor/test_workflow.py`, `tests/agent_executor/test_limits.py` |
| List a tenant's sessions: only its own, newest first, limit honoured, bad input refused | `tests/session_manager/test_api.py`, `tests/session_manager/test_manager_without_temporal.py` |
| Status endpoint for every ending, counters (calls, carried through continue-as-new), and status of a session with a large history | `tests/session_manager/test_api.py`, `tests/agent_executor/test_workflow.py` |
| Retries: a tool error goes to the model and is not retried. Infrastructure errors are retried up to a maximum, then `error` or `outcome unknown` depending on the tool. | `tests/agent_executor/test_workflow.py` |
| The manager and API run without Temporal, against an in-memory engine. The manager side imports no executor or Temporal code. | `tests/session_manager/test_manager_without_temporal.py`, `tests/architecture/test_boundaries.py` |
| Invariant under chaos: 24 sessions, 4 workers, random SIGKILLs, no duplicate effect | `tests/agent_executor/test_chaos.py` (and `tests/testkit/test_invariants.py` shows the checker can fail) |
| Fakes keep their promises: a notification is sent once per key, a sandbox is created once | `tests/fakes/test_fakes.py` |
| A worker process and the HTTP server run as real processes: a session started over HTTP is run to the end | `tests/agent_executor/test_e2e.py`, `tests/session_manager/test_server.py` |
| The API guide lists every real route and no route that does not exist | `tests/session_manager/test_docs.py` |

## Demos

The demos show the same properties live, through the HTTP API. `make demo` runs all of them (about 5 minutes);
the table of single demos is in the README. They are not part of `make test`.
