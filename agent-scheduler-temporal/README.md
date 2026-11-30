# agent-scheduler-temporal

A proof of concept of the agent scheduler and runtime on Temporal, in Python: admit agent sessions,
run each as a durable Temporal workflow, and recover correctly when workers die. Background:
`../docs/service-architecture.md`. Each design choice and the alternative rejected: `DESIGN_CHOICES.md`.

**The property it exists to prove:** when a worker is killed in the middle of a tool call, the
session resumes on another worker, the old worker cannot change anything, and no tool effect
happens twice.

```
make test               # unit tests, Temporal test environment with time skipping (~80 s)
make test-integration   # dev server + real processes: kill -9, SIGTERM, zombies, chaos, HTTP server (~4 min)
make demo               # one session run to the end on a worker process
make bench              # prints the measurements below (several minutes)
```

The Temporal servers (time-skipping test server and dev server) are **downloaded by the `temporalio`
SDK on first use** (`WorkflowEnvironment.start_time_skipping()` / `.start_local()`), so there is no
CLI or Docker step, but the host `temporal.download` must be reachable. Install:
`pip install -r requirements.txt`. Run the `make` targets from this folder.

## Architecture: who talks to whom

Temporal has three roles, and this PoC uses each for one component:

| Role | In this PoC | Does |
|------|-------------|------|
| **Client** | session manager (`session_manager.py`, via `temporal_engine.py`) | starts workflows; sends them updates and signals; queries and describes them. Runs no workflow code. |
| **Worker** | agent executor (`worker.py`) | hosts the code of the `AgentSession` workflow and the activities; runs it when Temporal hands it a task. |
| **Server** | the Temporal dev server | stores every session's history and hands tasks to workers. |

```
 client (HTTP API) ---> session manager ---gRPC---> Temporal server <---gRPC (long-poll)--- executor (worker)
                        quotas, who may talk       histories, timers,                       runs AgentSession
                        to which session           task queues                              and its activities
```

- **The manager and the executor never talk to each other.** The only channel is Temporal. The
  executor never calls the manager; the manager learns about sessions by asking Temporal (`describe`
  for a session's status and owner, the visibility API for a tenant's running count) whenever it needs
  to. They share no database, and the manager has none of its own:
  who owns a session and how many a tenant has running are kept on the workflows themselves, as
  search attributes (`TenantId`, `StartedBy`), and counted through Temporal's visibility API. The
  manager reads `agents.json`; the worker uses the fake tool, sandbox and notifier files under
  `--data-dir`.
- **A workflow is not a service or a process.** One `AgentSession` instance per session is a durable
  record of events on the server. When something happens to it (start, signal, timer, finished
  activity) the server hands a workflow task to some worker, which replays the history through the
  workflow code, decides the next step and returns. The next task may go to a different worker,
  which is why a killed worker does not lose the session.
- **Activities** (model, tool, sandbox, notification) also run in the executor process, but each is
  its own task that Temporal can retry on another worker.
- **Replaces the reconciler and epoch in `../docs/service-architecture.md`:** starting a workflow
  queues work for any live worker; Temporal's retries do the recovery; the activity attempt number
  does the fencing the epoch did.
- **Who runs Temporal:** nothing in this repo runs it as a service. The tests, demo and benchmark
  start a throwaway single-node in-memory dev server (`WorkflowEnvironment.start_local()`); `worker.py`
  and `server.py` take `--address` (default `localhost:7233`) and expect a server there. In
  production it would be a Temporal cluster or Temporal Cloud, run by whoever owns the platform.

### The engine interface (the manager does not depend on Temporal)

The manager reaches the thing that runs sessions only through `SessionEngine` (`engine.py`): `start`,
`status`, `counters`, `reply`, `reject`, `message`, `stop`. `temporal_engine.py` is the one implementation and
the only file on the manager's side that imports `temporalio`. To replace Temporal with an API call
or a message queue, write another class with those methods; `session_manager.py` and `api.py` do not
change. Two tests keep that true: `tests/test_manager_without_temporal.py` runs the whole manager and
API against an in-memory engine, and `tests/test_boundaries.py` walks the imports and fails if the
manager side (`session_manager`, `api`, `engine`, `agent`, `agent_store`) ever reaches the workflow,
the activities, the worker, the executor's data types or `temporalio`. Executor-only settings such as
`continue_after_steps` belong to the engine (`TemporalEngine(continue_after_steps=...)`), not to the
agent definition. Only the manager side is behind the interface: the workflow, activities and
worker are the Temporal-specific part by design, and would be rewritten for another engine.

## HTTP API

Ingress and auth are faked: every call carries `X-Tenant` and `X-User` headers, which are trusted.

| Call | What it does | Errors |
|------|--------------|--------|
| `POST /sessions` `{agent_id, version, message}` | admit and start a session (quota checked first); `201 {session_id}`, or `202 {session_id, status: "unknown"}` if it could not be told whether the session started (see below) | 429 over quota, 404 unknown agent, 422 bad tenant or user id |
| `GET /sessions/{id}` | `{session_id, status, counters}`; status is one of `running`, `finished`, `failed`, `stopped`, `expired`, `rejected`, `timed_out`, `step_cap`; counters are `model_calls`, `tool_calls`, `tool_denied`, `tool_outcome_unknown`, `tool_errors`, `tool_calls_by_tool`, or `null` if no worker can answer in time | 404 not this tenant's |
| `POST /sessions/{id}/replies` `{step, text}` | answer the question the session is waiting on | 404, 403 not the starting user, 409 not the open step, 410 ended, 503 no answer |
| `POST /sessions/{id}/rejections` `{step, reason}` | say no to that question; the session ends as `rejected` | as replies |
| `POST /sessions/{id}/messages` `{message_id, text}` | queue a message, shown to the model at the next step boundary; a repeated id is dropped | 404, 403, 410 |
| `POST /sessions/{id}/stop` | stop at the next step boundary | 404, 403, 410 |

A `202` on start means the session may exist: `GET /sessions/{id}` says `running` (it does, and it counts
against the quota) or `404` (it never started). The manager keeps nothing to clean up either way.

`step_cap` is a seventh ending beyond the six asked for: a session stopped by its step cap is
neither finished nor failed. `timed_out` means the active-run (lifetime) limit passed (the workflow ended itself, or the hard backstop fired), and `failed`
also covers a session an operator terminated. Counters count logical calls: a tool call retried on
another worker is one call. They do not count retries, tokens or cost. Any user of the session's tenant may read its status;
only the user who started it may reply, reject, message or stop (an assumption, see DESIGN_CHOICES).

## Layout (one module per component)

| Module | Component |
|--------|-----------|
| `api.py`, `session_manager.py` | session-manager: HTTP API (FastAPI), admission, per-tenant quotas, reply / reject / message / stop. No Temporal imports. |
| `engine.py`, `temporal_engine.py` | the interface the manager uses to reach the runner, and its Temporal implementation |
| `agent.py` | the agent definition (`AgentVersion`) and tool metadata (`ToolSpec`): what the manager knows about an agent. Engine-neutral. |
| `workflow.py`, `activities.py`, `models.py` | agent-executor: the `AgentSession` workflow and its activities; `models.py` is the executor's own data (inputs, signals, state) |
| `worker.py` | agent-executor: worker process |
| `server.py` | session-manager: runs the HTTP API (`python -m agent_scheduler_temporal.server`) |
| `tool_service.py`, `tools.py` | tool service: results by key, started markers, attempt fencing, effects ledger; tool metadata |
| `fault.py`, `harness.py`, `chaos.py`, `invariants.py` | test support: fault injection, worker processes, chaos run, end-of-run checks |

## How the property is enforced

| Mechanism | Where |
|-----------|-------|
| One workflow per session, id = session id. It only decides; every outside call is an activity. Replay-tested. | `workflow.py` |
| **Idempotency key** = session id + step. The tool service stores the result per key; a retry gets it back. | `tool_service.py` |
| **Fencing.** Temporal's activity attempt number goes with every call; the tool service keeps the highest per key and rejects lower ones, at the start and when recording a result. | `tool_service.py` |
| **Outcome unknown.** A "started" marker is committed before the tool runs. Retry finds marker and no result: idempotent tool runs again; non-idempotent tool returns "outcome unknown" to the model and is not called. No marker: safe to run. | `tool_service.py` |
| **Heartbeats** so a dead worker is noticed in seconds, not at the tool's timeout. | `activities.py`, `models.py` |
| **Retries.** A tool error (bad arguments, the tool itself) comes back to the model as an `error` result and is never retried. Only infrastructure errors are retried, at most 5 attempts in all; then an idempotent tool is reported as `error` and a non-idempotent one as `outcome unknown`. | `tools.py`, `tool_service.py`, `workflow.py` |
| **Waiting costs no worker:** a timer plus a signal; the session holds nothing while it waits. | `workflow.py` |

## What is real

- The `AgentSession` workflow and activities (`call_model`, `ensure_sandbox`, `run_tool`, `stop_sandbox`,
  `request_human`, `mark_expired`); updates for reply and reject (refused at once if not the open step); signals for message and stop; step cap; waiting expiry;
  active-run limit; continue-as-new.
- Worker processes (`python -m agent_scheduler_temporal.worker`), as separate OS processes. The crash tests use a
  real `SIGKILL`; the zombie tests use a real `SIGSTOP` / `SIGCONT`; a SIGTERM test checks the graceful
  shutdown (a running tool call finishes, 30 s grace by default).
- The session manager API and per-tenant admission quota.
- The tool service's logic, on a real SQLite file shared by the processes.
- The tests below, including the chaos run.

## What is faked

| Fake | Stands in for |
|------|---------------|
| `scripted_model.py`: a script per agent, including a looping "poison" script | llm-gateway and the model |
| `tools.py`: `lookup`, `set_value` (idempotent), `send_email`, `run_code` (not), with a delay | external APIs and the network proxy |
| `tool_service.py` as a whole | agent-network-proxy and the external APIs behind it |
| `sandbox.py`: records calls, says whether a sandbox was newly created | sandbox-controller |
| `notifier.py`: keyed notifications, expiry marks | notification service and the manager's expiry callback |
| `agents.json` + `agent_store.py` | agent-crud-service |
| Trusting the `X-Tenant` / `X-User` headers | ingress and auth |
| `fault.py` (env-var driven self-kill) | nothing real; test support only |

## What is not built (gaps)

- **Fencing does not stop a zombie that is frozen *after* it passed the check and *before* its
  effect; it lands late.** The tool service rejects stale attempts when they call it and when they
  record a result, but an effect already on its way (a real external API cannot be fenced) still
  happens. `test_crash.py::test_a_worker_frozen_after_the_fence_check_...` freezes a worker with
  SIGSTOP at that point and checks, for both tool kinds, that there is exactly one effect and no
  duplicate. For `send_email` the only effect is the zombie's, and it appears after the session has
  finished with "outcome unknown" (count 0 while frozen, 1 after SIGCONT). The remaining hazard is
  that late landing: a model that acts on "unknown" (for example by trying again under a new step,
  a new key) could still cause a second real effect, which this PoC does not prevent.
- **History is carried whole through continue-as-new.** That bounds the number of Temporal events,
  not the size of the payload; a long session with real model output would hit Temporal's payload
  size limit. A real design keeps the history in the session log (object store) and carries a
  pointer. Measured: one fake step adds about 230 bytes of JSON to the history (102 for the model
  action, 128 for the tool result); real model output would be far larger, and the limit itself was not
  reached or measured here.
  The workflow's result no longer includes the history (it is status, steps and counters, under 2 KB
  in the test, with about a megabyte of history), so the status endpoint does not read it. The history
  is still available through a `history` query, which needs a worker and must fit in one payload; it
  is meant for debugging and tests.
- **The active-run limit still counts waiting time.** It is measured from the session's start, so a
  session with several human waits can reach it even if no single wait expired (a "lifetime" limit).
  It is now enforced inside the workflow: checked at every step boundary, used to cap each human wait
  at the time left, carried through continue-as-new, and ending the session as `timed_out` through the
  normal cleanup, so the sandbox is stopped (tested). A tool call already running is not cut off: it
  can finish after the deadline, bounded by its own timeout. Defaults leave room for a multi-day wait
  (one wait may last 3 days, the session 7 days; ASSUMPTIONS, not tuned), and an agent whose waiting
  timer is not shorter than its limit is refused. A true "active time only" limit (not counting waits)
  is not built.
- **The hard backstop does no cleanup.** Temporal's execution timeout (the limit plus one hour,
  ASSUMPTION) is only there for a workflow that cannot enforce its own limit, for example when no
  worker is running. When it fires the workflow stops without running any code, so a sandbox it had
  would be left to the real sandbox controller's own deadline (the fake would leak). Tested: it is set,
  and it ends a session nothing is running (as `timed_out`).
- No real agent-crud-service, ingress/auth, sandbox, model, secret-manager or network proxy.
  No cancel of a human wait other than stop or reject, no per-tenant worker pools.
- No metrics, tracing or audit store. Per-session model and tool call counters exist (workflow state,
  read through the status endpoint), but no tokens, cost, retries or sandbox time, and nothing rolls
  them up per tenant or day.
- **The retry budget (5 attempts, ASSUMPTION) is shared with attempts lost to a dead worker**: Temporal counts
  a heartbeat timeout as an attempt, so a call that outlives five dying workers is reported as `error`
  or `outcome unknown` even though its tool never failed. The other activities (model, sandbox,
  notification) still retry without a maximum, because only the tool call has an effect to protect.
- A tool error is decided by the tool: only `ToolFailure` counts. A real tool backend would need a
  classification of its errors (a 400 is a tool error, a 503 is infrastructure); the fake tools raise
  the right type on purpose.
- Each tool call holds a thread for its whole duration (Python's default pool, a few per core), which
  caps concurrent tool calls per worker. Not tuned or measured.
- **No idempotency key on `POST /sessions`.** After a `202` (outcome unknown) a client that simply
  posts again could start a second session. It should `GET` the id first. Deriving the workflow id
  from a client-supplied key would make a retry safe; not built.
- There is no list endpoint: a caller needs the session id (`GET /sessions/{id}` gives one session's status).
- **The quota is counted, not transacted.** The count comes from Temporal's visibility store, which
  is updated a moment after a session starts or ends. Within one manager process admission is safe
  (a lock per tenant makes "count, then start" one step, and `start` waits for the new session to
  appear in visibility before returning, so the next check sees it). Across several manager
  processes, or on a visibility store that lags more than the 5 s the engine waits, a few extra
  sessions can get in. A slot also frees a moment after a session ends. Tested: concurrent starts in
  one process, and a slot freed after finish, stop, expiry and failure. Not tested: two processes,
  or a lagging store (the dev server's store lags by milliseconds, so the 5 s wait never ran out).
- **The visibility store needs `TenantId` and `StartedBy` registered as Keyword search attributes.**
  `server.py` and the test fixtures register them (idempotent). A real cluster needs an operator to
  do it once, and a visibility store that supports custom search attributes. The time-skipping test
  server does not, so the manager and API tests run on the dev server, in real time.
- **Workflow versioning is not handled.** Temporal rebuilds a running session by replaying its recorded
  history through the *current* workflow code, so changing that code (adding a step, a timer, a new
  check) can make replay take a different path from the history and fail with a non-determinism
  error, which stalls every session that started before the change. This PoC changes the workflow
  code freely and assumes no session outlives a deploy: there is no `workflow.patched` branching, no
  versioned workflow type, and no worker versioning, and nothing tests that code still replays
  histories recorded by an older version (the replay test only replays a history recorded by the same
  code). A real deployment needs a policy, for example patching, or routing old sessions to workers
  that still run the old code. The agent version pinned in each session's input is a different
  thing: it pins the agent definition, not the workflow code.
- Retention and history size limits are not addressed.

## Caveat: SQLite and a single-node dev server

SQLite and a single-node dev server with in-memory persistence prove the *logic*, not production
behaviour. With a real Temporal cluster you would see: durable multi-node history, real network
latency and partitions between workers and the server (so zombies are common, not rare), many
workers per task queue and rebalancing, and different timeout and retry behaviour under load. With
a real database for the tool service: network latency in every call, a different locking model (SQLite
has one writer; `BEGIN IMMEDIATE` is how that is used here), the need for real transactions across
the effect and the ledger, and failover. The measurements below are from one 4-core machine where the
server, the workers and the client all compete; they are not capacity numbers.

## Tests, by property

| Property | Tests |
|----------|-------|
| Fencing: lower attempt rejected; a late zombie cannot record a result | `test_tool_service.py` |
| Fencing: a frozen worker, resumed after another finished, is rejected and causes no second effect | `test_crash.py::test_a_frozen_worker_...` |
| Crash recovery: `kill -9` at four points (before marker, before effect, after effect, after result), idempotent and non-idempotent; `kill -9` from outside mid-call | `test_crash.py` |
| "Outcome unknown" appears in the model's input and the call is not repeated; no marker means run | `test_crash.py`, `test_tool_service.py` |
| Manager and API without Temporal, against an in-memory engine; the manager side imports no executor or Temporal code | `test_manager_without_temporal.py`, `test_boundaries.py` |
| Fencing, further: a worker frozen after it passed the check and before its effect: exactly one effect, no duplicate (it lands late) | `test_crash.py::test_a_worker_frozen_after_the_fence_check_...` |
| Graceful stop: SIGTERM mid tool call lets the call finish (one attempt, status ok, clean exit); a call longer than the grace period is cancelled and still not duplicated | `test_crash.py::test_sigterm_...` |
| Humans: reply or reject through an update, refused at once if not the open step (409), duplicate refused, first of reply and reject wins, ended (410), no worker to answer (503), tenant and responder checks, message during a tool call, stop, agent version pinned | `test_api.py` |
| Quota: per-tenant isolation, concurrent starts cannot squeeze past it, a slot is freed after finish, stop, expiry and failure, a tenant id that could alter the query is refused (422) | `test_api.py` |
| Start fails ambiguously (lost response, timeout, cancelled request): the session still counts and is reachable; error classification with a stub client | `test_api.py`, `test_engine_errors.py` |
| Active-run limit: enforced inside the workflow (sandbox stopped, waits capped, kept across continue-as-new), hard backstop set longer and ends a session nothing runs | `test_limits.py`, `test_api.py` |
| Timers and caps: poison script and step cap; waiting expiry; waiting holds no worker; a multi-day wait works with the defaults; continue-as-new | `test_workflow.py`, `test_limits.py` |
| Status endpoint (all endings), counters (logical calls, carried through continue-as-new), status of a session with a large history | `test_api.py`, `test_workflow.py` |
| Retries: a tool error goes to the model and is not retried; infrastructure errors are retried up to a maximum, then `error` / `outcome unknown` by tool kind | `test_workflow.py` |
| Manager and API without Temporal, against an in-memory engine; the manager side imports no executor or Temporal code | `test_manager_without_temporal.py`, `test_boundaries.py` |
| Invariant under chaos: 24 sessions, 4 workers, random SIGKILLs, no duplicate effect | `test_chaos.py` (+ `test_invariants.py` proves the checker can fail) |

## Measurements

Produced by `make bench` on the final code (re-run after the seven-item round); copied here from that run.

Machine: 4 vCPU, Intel(R) Xeon(R) Processor @ 2.10GHz; Python 3.13.18; dev server in-memory, one node.

### Throughput (60 sessions x 3 tool calls, tool delay 0, 3 runs each)

| workers | sessions/s per run | median |
|---|---|---|
| 1 | 22.5, 23.8, 24.8 | 23.8 |
| 2 | 25.3, 25.4, 29.5 | 25.4 |
| 4 | 29.0, 29.0, 27.1 | 29.0 |

### Worker death to resume (20 trials, 2 workers, SIGKILL mid tool call)

Settings: heartbeat interval 1.0 s, heartbeat timeout 3.0 s, sticky queue timeout 2 s, activity retry backoff starts at 1 s, tool delay 2 s.

| measure | p50 | p95 | min | max |
|---|---|---|---|---|
| kill -> next attempt starts (s) | 3.99 | 3.99 | 3.99 | 4.00 |
| kill -> session finished (s) | 10.06 | 10.07 | 10.05 | 10.07 |

n = 20 per row; with this n the p95 is set by the two or three slowest trials.

What the numbers do and do not say:

- **Throughput grows only a little with workers here** (about 24, 25 and 29 sessions/s with one, two and
  four workers; the three runs of each differ by several sessions/s, so the one-to-two step is within
  the noise). With everything on 4 shared cores, the likely limit is the dev server and the client, not
  the workers; this was not investigated, so treat that as a hypothesis. These numbers say nothing
  about a real cluster.
- **Death to resume is almost exactly the settings.** The next attempt starts about 4.0 s after the
  kill: the 3 s heartbeat timeout plus the 1 s first retry backoff. The spread is tiny because both
  are fixed timers; the surviving worker was already polling. It would be longer if no worker were
  free, and with a frozen (not killed) worker the poller can be handed the retry too (see
  DESIGN_CHOICES 30). Finishing takes about 6 s longer than the restart: the retried tool call
  sleeps 2 s, and the sticky-queue timeout (2 s) may add to it. That split was not measured, and
  about 2 s of the 6 is unexplained.
- Lowering the heartbeat timeout makes recovery faster and false alarms more likely on a slow worker.
  Only the 3 s value was measured.

