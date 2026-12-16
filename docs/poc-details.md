# PoC details

The short version is in the [README](../README.md). The design is in [DESIGN.pdf](../DESIGN.pdf), the
flows in [user-flow-diagram.md](user-flow-diagram.md), the choices in
[design-choices.md](design-choices.md), and what each test proves in [test-coverage.md](test-coverage.md).
This file holds the rest. Code paths are relative to `agent-scheduler-temporal/`.

## Words used

| Word | Meaning |
|------|---------|
| Workflow | One running session. Temporal remembers it, so it survives a dead worker. |
| Activity | One call to the outside: the model, a tool, the sandbox, a notification. |
| Idempotent tool | Running it twice with the same key has the same effect as running it once. |
| Fencing | Rejecting a call that comes from an older attempt than one already seen. |
| Zombie | A worker we thought was dead that is still running. |
| Step boundary | The moment between two steps of a session. |

## Other ways to run it

All `make` commands run from `agent-scheduler-temporal/` and use `.venv` if it exists.

```
make test-integration   # real processes: kill -9, SIGTERM, zombies, chaos, HTTP server (~4 min)
make bench              # print the measurements below (several minutes)
make temporal-start     # Temporal dev server on localhost:7233
make executor-start     # the agent executor (a worker), fake files in .run/data
make manager-start      # the HTTP API on http://127.0.0.1:8000, API docs at /docs
make servers-start      # all three (make servers-stop stops all three; each has its own -stop)
```

Call the API (ingress is faked, so the tenant and user come in headers):

```
curl -X POST localhost:8000/sessions -H 'X-Tenant: acme' -H 'X-User: alice' -H 'Content-Type: application/json' \
  -d '{"agent_id":"researcher","message":"Check the weather and report."}'
curl localhost:8000/sessions/<session_id> -H 'X-Tenant: acme' -H 'X-User: alice'
```

The Temporal servers (the test server and the dev server) are downloaded by the `temporalio` package the
first time they are used, so the first run can pause for a minute. You need no CLI and no Docker, but the
host `temporal.download` must be reachable. The failure demos only start Temporal, and leave it running
until `make servers-stop`.

The full API guide is in `session_manager/docs/api.md`. The running server also serves Swagger UI at
`/docs` and the OpenAPI description at `/openapi.json`.

## Where this code differs from the design

This is Option A in [DESIGN.pdf](../DESIGN.pdf) (Temporal, decision D2). On purpose:

- A human's response or rejection is an **update** with a validator, not a signal, so the caller learns at
  once whether it was taken.
- The manager sends a **stop signal**, which the workflow acts on at the next step boundary, so a tool call
  that is running is never cut off.
- The workflow **checks the deadline at each step boundary** and caps each human wait, so it can clean up.
  Temporal's execution timeout is only a longer backstop.
- I did not check the rest of the design document against this code.

Nothing here runs Temporal as a service. The tests, demo and benchmark start a throwaway single-node dev
server. `agent_executor/worker.py` and `session_manager/main.py` take `--address` (default `localhost:7233`)
and expect a server there. In production it would be a Temporal cluster or Temporal Cloud.

The session manager reaches Temporal only through `SessionEngine` (`session_manager/service/engine.py`).
`TemporalClient` is the one implementation, so another engine means one new class (enforced by
`tests/architecture/`).

## Fakes in detail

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

A SIGTERM test checks graceful shutdown: a running tool call finishes (30 s grace by default).

## Gaps (full list)

### Safety

- **A frozen worker's effect can land late.** The tool service rejects calls and results from an old
  attempt. But if a worker freezes just after it passed that check and before it did its effect, the
  effect still happens when the worker wakes up. A real outside API cannot be fenced from our side.

  A test freezes a worker at exactly that point, for both kinds of tool
  (`tests/agent_executor/test_crash.py::test_a_worker_frozen_after_the_fence_check_...`). It finds exactly one
  effect and no duplicate. For `send_email`, the only effect is the frozen worker's. It appears after the
  session has already finished with "outcome unknown": 0 effects while frozen, 1 after it wakes up.

  What remains: if the model reacts to "unknown" by trying again under a new step (a new key), a second
  real effect could happen. This PoC does not prevent that.
- **Workflow version changes are not handled for running sessions.** Temporal rebuilds a running session by replaying its recorded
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
- **Retry budget on deploys.** A rolling deploy stops workers, and each stop of a worker that is running a
  tool call counts as one attempt (the same way a dead worker does). A session that is running a tool call
  during several deploys, or one slow deploy, can use up its 5 attempts and be reported as `error` or
  `outcome unknown`, though nothing was wrong with the tool. Not handled. Graceful shutdown (SIGTERM lets a
  running call finish) helps, but a deploy that outlasts the grace period still kills the call.
- **No backpressure on model calls.** Nothing limits how many model calls run at once, and a 429 from the
  model is not treated as a signal to slow down. A fix: a Temporal activity concurrency limit on the model
  activity, and treating a 429 as "wait, then retry" rather than as a failure. Not built.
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
  attributes. `session_manager/main.py` and the test fixtures register them (safe to repeat). On a real
  cluster an operator must do it once, and the visibility store must support custom search attributes. The
  time-skipping test server does not, so the manager and API tests run on the dev server, in real time.
- **No idempotency key on `POST /sessions`.** After a `202`, a client that simply posts again could start
  a second session. It should `GET` the session first. Building the workflow id from a key the client
  supplies would make a retry safe. This is not built.
- **The list endpoint has no paging.** `GET /sessions` lists the caller's tenant's sessions, newest first,
  up to 1000 (`?limit=`), with id, who started it and status but no counters. A tenant with more than 1000
  sessions cannot see the older ones. It reads Temporal's visibility store, so it can lag a moment behind
  a start.

### History and size

- **The conversation is in the session log, not in Temporal.** The model activity reads its context from the log by
  tenant and session; the workflow carries progress only (step, counters, messages not yet logged), through
  continue-as-new too. So the conversation no longer travels through Temporal: the model activity's input is the same size
  at step 50 as at step 0 (a test checks that). The workflow's event history still gains events with every step until it
  continues as new, as before; only the size of what each event carries stopped depending on the conversation. There is no `history` query any more: the log is where
  to look. `agent_executor.session_log.context.build_context` rebuilds the whole conversation from the log; what the model
  was shown for one call is that, fitted to its budget (`agent_executor.context.builder.ContextBuilder.view`, with the same
  step and model).
- **Sessions that were running when this change was deployed cannot continue**: their conversation is in the old
  workflow history, not in the log. Drain the executor first.
- **The model is shown what fits its budget, not always the whole conversation.** See [large-context-proposal.md](large-context-proposal.md): the oldest whole steps are dropped, with a marker; the log keeps everything.
- **Retention is the log's** (30 days after a session ends, per tenant).

### Not built at all

- Keeping dropped detail visible to the model (stubs it can read back, summaries: phases 2 and 3 of the large-context plan), and measuring the budget on a real model: the token count is an estimate and the numbers in `context.toml` are assumptions (SLOG-3).
  We do not save checkpoints, shorten old history into a summary, or cope with an agent that has a very
  large number of tools.
- Real versions of: agent-crud-service, login and ingress, sandbox, model, secret-manager, network proxy.
- Cancelling a human wait (other than by stop or reject), and separate worker pools per tenant.
- Metrics, tracing and an audit store. Per-session counters exist, but there are no tokens, cost, retry
  counts or sandbox time, and nothing adds them up per tenant or per day.
- Each tool call holds a thread for its whole duration (Python's default pool has a few per core). This
  limits concurrent tool calls per worker. Not tuned or measured.

## Where I stopped (full list)

- **Logging, tracing, monitoring.** No framework added. I did not read the server logs closely or add more
  logs for debugging.
- **The code tool is fake.** I wanted a simple real code executor, but did not add one.
- **Tests.** I did not review the integration and unit tests.
- **Code review and restructuring.** The agent executor code and the shared folder need another pass.
- **A real Temporal cluster.** I only used a local dev server.
- **Deploying the services on a cluster.** Including running several session-manager pods. With more than
  one pod, the small lock that checks the quota would not be enough.
- **A real database, an env file, Docker images and deployment files.**
- **Database change management** (migrations).
- **A real load test.** `make demo-waiting` and `make demo-active` run 500 sessions, but with fake tools
  and a fake model on one machine. I did not test many agents at once making real tool and model calls.
- **Data cleanup.** Nothing removes old sessions or their data.
- **Long-running agent chat.** Not built for very long conversations.

What a real database and a real Temporal cluster would change is one row in
[poc-vs-production.md](poc-vs-production.md) (STORE-1).

## Measurements

Produced by `make bench` on the final code (re-run after the folder restructure was merged). Copied from
that run. They come from one 4-core machine where the server, the workers and the client all compete for
the same CPU. They are not capacity numbers.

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
  [design-choices.md](design-choices.md), "Crash handling").
- **Finishing takes about 6 s longer than the restart.** The retried tool call sleeps 2 s, and the
  2 s sticky-queue timeout may add to it. That split was not measured, and about 2 s of the 6 is
  unexplained.
- A shorter heartbeat timeout would make recovery faster, but also more false alarms on a slow worker.
  Only the 3 s value was measured.
