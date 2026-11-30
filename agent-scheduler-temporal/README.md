# agent-scheduler-temporal

A proof of concept for an agent scheduler and runtime. It is written in Python and built on Temporal.
It admits agent sessions, runs each one as a long-lived Temporal workflow, and recovers when a worker dies.

Background: `../docs/service-architecture.md`. Every design choice, and the option we rejected, is in
`DESIGN_CHOICES.md`.

**The promise it is built to prove:** if a worker is killed in the middle of a tool call, the session
carries on from another worker, the old worker can no longer change anything, and no tool effect
happens twice.

## Words used here

| Word | Meaning |
|------|---------|
| Workflow | One running session. Temporal remembers it, so it survives a dead worker. |
| Activity | One call to the outside: the model, a tool, the sandbox, a notification. |
| Idempotent tool | Running it twice with the same key has the same effect as running it once. |
| Fencing | Rejecting a call that comes from an older attempt than one already seen. |
| Zombie | A worker we thought was dead that is still running. |
| Step boundary | The moment between two steps of a session. |

## Run it

```
make test               # unit tests, Temporal test environment with time skipping (~80 s)
make test-integration   # real processes: kill -9, SIGTERM, zombies, chaos, HTTP server (~4 min)
make demo               # run one session to the end on a worker process
make bench              # print the measurements below (several minutes)
make docs               # refresh session_manager/docs/openapi.json from the code
```

Install with `pip install -r requirements.txt`, and run the `make` commands from this folder.

To run the two services yourself, against a Temporal server on `localhost:7233`:

```
python -m agent_executor.worker --address localhost:7233 --data-dir /tmp/rt   # the executor (a worker)
python -m session_manager.main --address localhost:7233                        # the HTTP API
```

The Temporal servers (the test server and the dev server) are downloaded by the `temporalio` package
the first time they are used (`WorkflowEnvironment.start_time_skipping()` and `.start_local()`). You need
no CLI and no Docker, but the host `temporal.download` must be reachable.

## How it fits together

Temporal has three roles. This project uses each one for one part:

| Role | Used for | What it does |
|------|----------|--------------|
| Client | the session manager (`session_manager/`, through `session_manager/client/temporal_client.py`) | starts workflows, sends them updates and signals, and asks about them. It runs no workflow code. |
| Worker | the agent executor (`agent_executor/`) | holds the code of the workflow and the activities, and runs it when Temporal hands it a task. |
| Server | the Temporal dev server | stores the history of every session and hands tasks to workers. |

```
 caller (HTTP) --> session manager --gRPC--> Temporal server <--gRPC (polls)-- executor (worker)
                   quotas, who may act        histories, timers,                runs the workflow
                   on which session           task queues                       and its activities
```

- **The manager and the executor never talk to each other.** Temporal is the only link. The executor
  never calls the manager. The manager asks Temporal when it needs to know something: `describe` for a
  session's status and owner, and the visibility API for how many sessions a tenant has running.
- **They share no database, and the manager has none.** Who owns a session, and which tenant it
  belongs to, are stored on the workflow itself as search attributes (`StartedBy`, `TenantId`). The
  manager reads `session_manager/repo/agents.json`. The worker uses fake tool, sandbox and notifier files under `--data-dir`.
- **A workflow is not a process.** It is a record of events on the server. When something happens to it
  (it starts, a signal arrives, a timer fires, an activity finishes), the server gives a task to a
  worker. The worker replays the record through the workflow code, decides the next step, and returns.
  The next task can go to a different worker. That is why a killed worker does not lose the session.
- **Activities run in the executor too**, but each one is its own task that Temporal can retry on
  another worker.
- **This is Option A in `../docs/service-architecture.md`** (Temporal, chosen for the first implementation).
  Option B (a state table, a reconciler and an epoch) is not used here. Starting a workflow puts work
  on a queue for any live worker, Temporal's retries do the recovery, and the activity attempt number
  does the job the epoch does in Option B.
- **Where this code differs from that document, on purpose:**
  - The document sends a human's response or rejection as a signal. Here they are **updates** with a
    validator, so the caller learns at once whether they were taken (`DESIGN_CHOICES.md`, item 67).
  - The document says the manager cancels a session. Here it sends a **stop signal**, which the workflow
    acts on at the next step boundary, so a tool call that is running is never cut off.
  - The document says the deadline is a workflow timer. Here the workflow **checks the deadline at each
    step boundary** and caps each human wait, so it can clean up (item 74). Temporal's execution timeout
    is only a longer backstop.
  - I did not check the rest of that document against this code.
- **Who runs Temporal?** Nothing here runs it as a service. The tests, demo and benchmark start a
  throwaway single-node dev server. `agent_executor/worker.py` and `session_manager/main.py` take `--address` (default
  `localhost:7233`) and expect a server there. In production it would be a Temporal cluster or Temporal
  Cloud, run by whoever owns the platform.

### The engine interface

The session manager's service talks to the thing that runs sessions only through `SessionEngine`
(`session_manager/service/engine.py`). It has these calls: `start`, `status`, `counters`, `reply`, `reject`,
`message`, `stop`, plus `count_running` and `owner`.

`TemporalClient` (`session_manager/client/temporal_client.py`) is the one implementation, and the only file in
the session manager that imports `temporalio`. It does not import the executor either. It knows the executor
only through `shared/contract.py`: the names of the workflow and of what it accepts, and the data that crosses
between the two services. The executor's workflow binds its handlers to the same names.

To replace Temporal with an API call or a message queue, write another class with those calls and change one
line in `session_manager/main.py`. The handler, the service and the repo do not change. Two tests keep this true:

- `tests/session_manager/test_manager_without_temporal.py` runs the whole manager and API against an in-memory
  engine.
- `tests/architecture/test_boundaries.py` reads the imports and fails, naming the import, if any part reaches
  further than its rule allows (for example the handler importing the client, or the executor importing the
  session manager).

Settings that only the executor cares about, such as `continue_after_steps`, belong to the client
(`TemporalClient(continue_after_steps=...)`), not to the agent definition.

Only the session manager is behind this interface. The workflow, the activities and the worker are the
Temporal-specific part, and would be rewritten for another engine.

## HTTP API

Six calls: start a session, read its status, and reply, reject, message or stop it. The full guide is in
`session_manager/docs/api.md`. A machine-readable copy, `session_manager/docs/openapi.json`, is generated from
the code, and a test fails if it is out of date (`make docs` refreshes it).

## Code layout

One folder for each service. The session manager is split into layers.

```
session_manager/              service 1: the HTTP API (FastAPI)
  handler/                      HTTP in and out: routes.py, schemas.py
  service/                      the rules: manager.py (admission, quotas, who may act), engine.py (the interface)
  repo/                         agent definitions: agent_repo.py, agents.json
  client/                       temporal_client.py: TemporalClient, how the service reaches the executor
  docs/                         api.md, layers.md, openapi.json
  main.py                       starts the server and wires the layers together
agent_executor/               service 2: the workflow and the worker
  workflow.py, activities.py, worker.py, models.py (its own settings and data)
tool_service/                 service 3: results by key, started markers, fencing, effects ledger
  service.py, tools.py (the fake tools), fault.py (crash hooks used by tests)
shared/                       what the services have to agree on
  contract.py (workflow names, input and result), agent.py (agent and tool types),
  tool_catalog.py (tool details), db.py (SQLite helper)
fakes/                        stand-ins for services that are not built: scripted_model.py, sandbox.py, notifier.py
testkit/                      test support: harness.py (worker processes), chaos.py, invariants.py
scripts/                      demo.py, bench.py, export_openapi.py
tests/                        one folder per service, plus architecture/ (the import rules)
```

Which folder may import which is a table in `tests/architecture/test_boundaries.py`. In short: the handler
imports only the service; the service imports the repo and the agent types; only `client/` and `main.py` import
`temporalio`; the executor, the tool service and the fakes never import the session manager.

## How the promise is kept

| Mechanism | Where |
|-----------|-------|
| **One workflow per session**, with the session id as its id. The workflow only decides. Every call to the outside is an activity. A test replays a recorded run to check the workflow is deterministic. | `agent_executor/workflow.py` |
| **Idempotency key** = session id + step. The tool service stores the result for each key. A retry gets the stored result back. | `tool_service/service.py` |
| **Fencing.** Every call carries Temporal's attempt number. The tool service keeps the highest one per key and rejects lower ones, both at the start of a call and when a result is saved. | `tool_service/service.py` |
| **Outcome unknown.** A "started" marker is saved before a tool runs. On a retry that finds a marker but no result: an idempotent tool runs again, and a non-idempotent tool is not called. The model is told "outcome unknown". With no marker, running is safe. | `tool_service/service.py` |
| **Heartbeats**, so a dead worker is noticed in seconds, not after the tool's whole timeout. | `agent_executor/activities.py`, `agent_executor/models.py` |
| **Retries.** A tool error (bad arguments, or the tool itself) goes back to the model as an `error` result and is never retried. Only infrastructure errors are retried, at most 5 attempts in all. After that, an idempotent tool is reported as `error` and a non-idempotent one as `outcome unknown`. | `tool_service/tools.py`, `tool_service/service.py`, `agent_executor/workflow.py` |
| **Waiting costs no worker.** A waiting session is just a timer and a signal. It holds nothing. | `agent_executor/workflow.py` |

## What is real

- The `AgentSession` workflow and its activities (`call_model`, `ensure_sandbox`, `run_tool`,
  `stop_sandbox`, `request_human`, `mark_expired`).
- Replies and rejections as updates (refused at once if they are not for the open step), and signals for
  messages and stop.
- The step cap, the waiting timer, the active-run limit, and continue-as-new.
- Workers as separate OS processes. The crash tests use a real `SIGKILL`. The zombie tests use a real
  `SIGSTOP` and `SIGCONT`. A SIGTERM test checks the graceful shutdown: a running tool call finishes
  (30 s grace by default).
- The session manager API and the per-tenant quota.
- The tool service's logic, on a real SQLite file shared by the processes.
- The tests below, including the chaos run.

## What is faked

| Fake | Stands in for |
|------|---------------|
| `fakes/scripted_model.py`: a fixed script per agent, including a looping "poison" script | the model and llm-gateway |
| `tool_service/tools.py`: `lookup` and `set_value` (idempotent), `send_email` and `run_code` (not), with an optional delay | outside APIs and the network proxy |
| `tool_service/service.py` as a whole | agent-network-proxy and the APIs behind it |
| `fakes/sandbox.py`: records calls and says whether a sandbox is new | sandbox-controller |
| `fakes/notifier.py`: notifications sent once per key, expiry marks | the notification service, and the manager's expiry callback |
| `session_manager/repo/agents.json` and `session_manager/repo/agent_repo.py` | agent-crud-service |
| Trusting the `X-Tenant` and `X-User` headers | ingress and auth |
| `tool_service/fault.py`: a process kills or freezes itself on request | nothing real; test support only |

## What is not built (gaps)

### Safety

- **A frozen worker's effect can land late.** The tool service rejects calls and results from an old
  attempt. But if a worker freezes just after it passed that check and before it did its effect, the
  effect still happens when the worker wakes up. A real outside API cannot be fenced from our side.

  A test freezes a worker at exactly that point, for both kinds of tool
  (`tests/agent_executor/test_crash.py::test_a_worker_frozen_after_the_fence_check_...`). It finds exactly one effect and no
  duplicate. For `send_email`, the only effect is the frozen worker's. It appears after the session has
  already finished with "outcome unknown": 0 effects while frozen, 1 after it wakes up.

  What remains: if the model reacts to "unknown" by trying again under a new step (a new key), a second
  real effect could happen. This PoC does not prevent that.
- **Workflow versioning is not handled.** Temporal rebuilds a running session by replaying its recorded
  history through the current workflow code. If you change that code (add a step, a timer, a check),
  replay can take a different path from the history and fail. That stalls every session that started
  before the change.

  This PoC changes the workflow code freely and assumes no session outlives a deploy. It has no
  `workflow.patched` branches, no versioned workflow type and no worker versioning. Nothing tests that
  the code still replays histories recorded by an older version. (The replay test only replays a history
  recorded by the same code.) A real deployment needs a policy, such as patching, or sending old
  sessions to workers that still run the old code.

  The agent version stored in each session is a different thing: it pins the agent definition, not the
  workflow code.

### Time limits

- **The active-run limit counts waiting time.** It is measured from the start of the session. So a
  session with several human waits can reach it even if no single wait ran out.

  The workflow enforces it itself. It checks the deadline at every step boundary, caps each human wait
  at the time left, keeps the deadline across continue-as-new, and ends as `timed_out` through the normal
  cleanup, so the sandbox is stopped. This is tested.

  A tool call that is already running is not cut off. It can finish after the deadline, up to its own
  timeout.

  The defaults leave room for a multi-day wait: one wait may last 3 days, the whole session 7 days.
  These numbers are assumptions and were not tuned. An agent whose waiting timer is not shorter than its
  limit is refused. A limit that counts only active time, not waiting, is not built.
- **The hard backstop does no cleanup.** Temporal's execution timeout is set to the limit plus one hour
  (an assumption). It exists for a workflow that cannot enforce its own limit, for example when no worker
  is running. When it fires, the workflow stops without running any code, so its sandbox would be left
  behind. With a real sandbox controller, its own deadline would clean it up. The fake would leak it.
  Tested: the backstop is set, and it ends a session that nothing is running (as `timed_out`).

### Retries

- **Dead workers use up the retry budget.** The limit of 5 attempts is an assumption. Temporal counts a
  heartbeat timeout as an attempt. So a call that outlives five dying workers is reported as `error` or
  `outcome unknown`, even though its tool never failed.
- **Only tool calls have a limit.** The model, sandbox and notification activities still retry forever,
  because only a tool call has an effect to protect.
- **Tool errors are decided by the tool.** Only `ToolFailure` counts as a tool error. A real tool backend
  would need a rule for its errors (a 400 is a tool error, a 503 is infrastructure). The fake tools raise
  the right type on purpose.

### Quota and sessions

- **The quota is counted, not locked in a transaction.** The count comes from Temporal's visibility
  store, which updates a moment after a session starts or ends.

  Inside one manager process it is safe. A lock per tenant makes "count, then start" one step, and
  `start` waits (up to 5 s) for the new session to appear in visibility, so the next check sees it.

  Across several manager processes, or with a visibility store that lags more than 5 s, a few extra
  sessions can get in. A slot also frees a moment after a session ends.

  Tested: concurrent starts in one process, and a slot freed after finish, stop, expiry and failure.
  Not tested: two processes, or a slow store. The dev server's store lags by milliseconds, so the 5 s
  wait never ran out.
- **The search attributes must be registered.** `TenantId` and `StartedBy` must exist as Keyword search
  attributes. `session_manager/main.py` and the test fixtures register them (safe to repeat). On a real cluster an
  operator must do it once, and the visibility store must support custom search attributes. The
  time-skipping test server does not, so the manager and API tests run on the dev server, in real time.
- **No idempotency key on `POST /sessions`.** After a `202`, a client that simply posts again could start
  a second session. It should `GET` the session first. Building the workflow id from a key the client
  supplies would make a retry safe. This is not built.
- **No list endpoint.** A caller needs the session id. `GET /sessions/{id}` gives one session's status.

### History and size

- **The history is carried whole through continue-as-new.** That limits the number of Temporal events,
  but not the size of the data. A long session with real model output would hit Temporal's payload size
  limit. A real design keeps the history in the session log (an object store) and carries only a
  pointer.

  Measured: one fake step adds about 230 bytes of JSON to the history (102 for the model's action, 128
  for the tool result). Real model output would be much larger. The limit itself was not reached or
  measured.

  The workflow's result does not contain the history. It is only status, steps and counters (under 2 KB
  in the test, with about a megabyte of history), so the status endpoint does not read the history. The
  history is available through a `history` query. That query needs a worker, and the answer must fit in
  one payload. It is meant for debugging and tests.
- **Retention and history size limits are not addressed.**

### Not built at all

- Real versions of: agent-crud-service, login and ingress, sandbox, model, secret-manager, network proxy.
- Cancelling a human wait (other than by stop or reject), and separate worker pools per tenant.
- Metrics, tracing and an audit store. Per-session counters exist, but there are no tokens, cost, retry
  counts or sandbox time, and nothing adds them up per tenant or per day.
- Each tool call holds a thread for its whole duration (Python's default pool has a few per core). This
  limits concurrent tool calls per worker. Not tuned or measured.

## Caveat: SQLite and a single-node dev server

SQLite and a single-node dev server with in-memory storage prove the logic. They do not prove how it
behaves in production.

With a real Temporal cluster you would also see:
- history stored durably across several nodes;
- real network delays and splits between workers and the server, so zombies would be common, not rare;
- many workers on one queue, with work moving between them;
- different timeout and retry behaviour under load.

With a real database for the tool service you would also see:
- network delay on every call;
- a different locking model (SQLite allows one writer, and `BEGIN IMMEDIATE` is how this code uses it);
- the need for real transactions across the effect and the ledger;
- failover.

The measurements below come from one 4-core machine where the server, the workers and the client all
compete for the same CPU. They are not capacity numbers.

## Tests, by property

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
| Status endpoint for every ending, counters (calls, carried through continue-as-new), and status of a session with a large history | `tests/session_manager/test_api.py`, `tests/agent_executor/test_workflow.py` |
| Retries: a tool error goes to the model and is not retried. Infrastructure errors are retried up to a maximum, then `error` or `outcome unknown` depending on the tool. | `tests/agent_executor/test_workflow.py` |
| The manager and API run without Temporal, against an in-memory engine. The manager side imports no executor or Temporal code. | `tests/session_manager/test_manager_without_temporal.py`, `tests/architecture/test_boundaries.py` |
| Invariant under chaos: 24 sessions, 4 workers, random SIGKILLs, no duplicate effect | `tests/agent_executor/test_chaos.py` (and `tests/testkit/test_invariants.py` shows the checker can fail) |

## Measurements

Produced by `make bench` on the final code (re-run after the folder restructure was merged). Copied from that run.

Machine: 4 vCPU, Intel(R) Xeon(R) Processor @ 2.10GHz; Python 3.13.18; dev server in memory, one node.

### Throughput (60 sessions x 3 tool calls, tool delay 0, 3 runs each)

| workers | sessions/s per run | median |
|---|---|---|
| 1 | 25.3, 24.3, 25.3 | 25.3 |
| 2 | 28.3, 29.1, 28.4 | 28.4 |
| 4 | 31.3, 27.6, 28.9 | 28.9 |

### Worker death to resume (20 trials, 2 workers, SIGKILL during a tool call)

Settings: heartbeat interval 1.0 s, heartbeat timeout 3.0 s, sticky queue timeout 2 s, activity retry
backoff starts at 1 s, tool delay 2 s.

| measure | p50 | p95 | min | max |
|---|---|---|---|---|
| kill -> next attempt starts (s) | 3.99 | 3.99 | 3.99 | 4.01 |
| kill -> session finished (s) | 10.06 | 10.07 | 10.06 | 10.08 |

n = 20 per row. With this few trials, the p95 is decided by the two or three slowest.

What the numbers say, and what they do not:

- **Throughput grows a little with more workers.** It was about 25, 28 and 29 sessions/s with one, two
  and four workers. Going from one worker to two helped: every run with two workers (28.3 to 29.1) was
  faster than every run with one (24.3 to 25.3). Going from two to four did not clearly help: the runs
  overlap (27.6 to 31.3 against 28.3 to 29.1). All of it ran on 4 shared cores, so the dev server and the
  client are the likely limit, not the workers. This was not investigated, so treat it as a guess. These
  numbers say nothing about a real cluster.
- **Time to resume is almost exactly the settings.** The next attempt starts about 4.0 s after the kill:
  the 3 s heartbeat timeout plus the 1 s first retry delay. The spread is tiny because both are fixed
  timers, and the surviving worker was already polling. It would be longer if no worker were free. With
  a frozen worker (not a killed one), its waiting poll can be handed the retry too (see
  `DESIGN_CHOICES.md`, item 30).
- **Finishing takes about 6 s longer than the restart.** The retried tool call sleeps 2 s, and the
  2 s sticky-queue timeout may add to it. That split was not measured, and about 2 s of the 6 is
  unexplained.
- A shorter heartbeat timeout would make recovery faster, but also more false alarms on a slow worker.
  Only the 3 s value was measured.
