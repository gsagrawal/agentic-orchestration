# Design choices: agent-scheduler-temporal

The choices made while building the proof of concept, and what was rejected instead. The services and why Temporal are in
[DESIGN.pdf](../DESIGN.pdf), and the flows in [user-flow-diagram.md](user-flow-diagram.md). Gaps are listed in the project `README.md` under
"What is not built". Numbers here are assumptions, not tuned values.

## Tool service (no duplicate effects, no zombie writes)

- **A plain Python class over a SQLite file, shared by several worker processes.** Rejected: an HTTP service (nothing needs it yet).
- **Each check-and-write runs in one `BEGIN IMMEDIATE` transaction, on its own connection.** This makes the stale-attempt
  check and the "started" marker one step across processes. Rejected: Python locks (they don't work across processes).
- **Two transactions per call, with the tool running in between.** The "started" marker is saved before the tool runs, so
  if the worker is killed mid-run we know the outcome is unknown. Rejected: one transaction (nothing would survive a crash).
- **An old attempt is refused.** If an attempt number is lower than the highest seen, it is rejected. The same number is
  allowed, so a plain repeat is not mistaken for an old worker. Rejected: last writer wins.
- **Idempotent fake tools are de-duplicated in the ledger by key.** This models a backend that honours the key. Rejected: a
  UNIQUE constraint, because "no duplicate effects" would then be true by construction and the test could never fail.
- **A tool error is a result, not a crash.** It is stored as an `error` result and the model reads it. A retry after a
  crash gets the same stored answer. Any other exception is treated as an infrastructure problem and retried.
- **Tool details live in one shared catalog** (`shared/tool_catalog.py`). The tool service keeps its own idempotent flag
  and never trusts the caller's.

## Workflow and activities

- **The grant check runs inside the workflow, not as an activity.** The agent version is workflow input, so it is a lookup.
- **The attempt number comes from Temporal** (`activity.info().attempt`), which keeps it even if a worker dies. Rejected:
  our own counter.
- **An old attempt is a non-retryable error,** since retrying can never succeed. An unknown model action or unknown tool
  fails the session for the same reason.
- **Infrastructure retries stop at 5 attempts.** After that an idempotent tool is reported as `error` (safe to retry
  later) and a non-idempotent one as `outcome unknown`. Attempts lost to a dead worker count toward the 5.
- **Signal and update handlers only record what arrived.** The main loop acts on it between steps, so a tool call in
  progress is never interrupted. `open_step` is set before the notification goes out so an early reply is kept.
- **Workflow state is set up in `@workflow.init`, not in `run()`.** A signal can arrive before `run()` starts, and `run()`
  used to wipe a message id that had just been recorded. A review found this; a test failed before the fix.
- **Blocking SQLite calls run in threads** (`asyncio.to_thread`) so heartbeats keep going.
- **Counters live in the workflow and count logical calls** (a retried call counts once). They carry over on
  continue-as-new. Rejected: counting attempts in the tool service, or in search attributes (a second copy).
- **The workflow result is small and fixed** (status, steps, counters). The full history is a `history` query, which needs
  a running worker. Rejected: putting history in the result (it grows with the session and must fit in one payload).

## Human interaction

- **Reply and reject are Temporal updates with a validator. Message and stop are signals.** The API learns at once whether
  a reply was taken: 202 (taken), 409 (wrong step or already answered), 410 (session over), 503 (no worker). Rejected:
  query then signal (there is a gap, and a dropped signal looked accepted).
- **Reject ends the session as `rejected`.** Whichever of reply and reject arrives first for a step wins.
- **`SessionStatus` says how a session ended:** finished, step_cap, stopped, expired, rejected, timed_out, failed.
  `step_cap` is its own status so the safety limit is visible.
- **The login is faked with `X-Tenant` and `X-User` headers.** Assumption: a real ingress sets them. Only the user who
  started a session may reply, reject, message or stop it. Any user in the tenant may read its status. Another tenant's
  session answers 404, never 403. Ids are `[A-Za-z0-9_.-]{1,64}` because they go into queries and workflow ids.
- **Duplicate messages are dropped by a client-chosen `message_id`,** remembered in workflow state.
- **Queries time out after 5 s** and answer 503 or `null` when no worker is running. They never report a false zero.

## Quota and admission

- **The session manager keeps no state of its own.** Tenant and starting user are search attributes on the workflow, and
  admission counts the running workflows. Rejected: an ownership table (two sources of truth that disagree after an
  unclear start).
- **Admission is one-at-a-time per tenant within a process,** and `start` waits up to 5 s for the new workflow to show up
  in the count. Without the wait, a second start slipped past the limit. Admission across several manager processes is
  not handled yet.
- **If a start fails with an unclear result, nothing is undone.** The API answers 202 with `status: unknown`, and a later
  `GET` says `running` or 404. Rejected: rollback or retry (could delete or double-start a real session).

## Timers and limits

- **The active-run limit is enforced inside the workflow,** checked between steps. It also caps each human wait. A
  Temporal execution timeout sits one hour beyond it as a backstop, so the sandbox is still stopped. Time spent waiting
  for a human counts toward the limit (a lifetime limit; "active time only" would need a second clock). A tool call
  already in progress can run past the deadline.
- **`wait_expiry_s` must be below `active_limit_s`** (checked by `AgentVersion`). Defaults: wait 3 days, session 7 days.
- **Continue-as-new** happens after `continue_after_steps` steps, or when Temporal suggests it. Step numbers carry on so
  idempotency keys stay unique, and the sandbox is kept.

## Crash handling

- **Heartbeats are sent from the event loop while the tool runs in a thread** (timeout 3 s, interval 1 s).
- **Sticky-queue timeout is 2 s.** Crash tests took 14.5 s with the default and 6.5 s with 2 s.
- **A worker gets 30 s to shut down cleanly** on SIGTERM, so a running tool call can finish (it matches the slowest fake
  tool). A longer call is cancelled and ends as "outcome unknown" with one effect.
- **Faults are injected with environment variables** (`tool_service/fault.py`) to kill or freeze a worker at a named
  point. Rejected: killing from outside only (cannot hit "after the effect, before the result").
- **Old workers ("zombies") are tested with SIGSTOP/SIGCONT.** The test checks every zombie attempt is lower than the
  winner and was rejected, not an exact list. A worker frozen after the stale-attempt check needed no fix (one effect).
  Rejected: re-checking the attempt inside the effect's own transaction (a real external API cannot be fenced that way).
- **A recreated sandbox is detected in the workflow,** and the model sees a system message.

## Tests and measurements

- **Chaos tests use SIGKILL only,** and check they are not vacuous (at least 2 kills, one retried tool call). The
  invariant checker has its own tests that feed it broken states.
- **Each test gets its own Temporal environment** (a left-over session stalls time skipping). Manager and API tests run
  on the dev server in real time with a unique tenant each. Timer tests start the workflow directly on the time-skipping
  server, which has no custom search attributes.
- **Benchmark numbers are printed by the script,** never written by hand. One machine, everything shared.

## Code layout

- **One folder per service** (`session_manager`, `agent_executor`, `tool_service`), plus `shared/` (contract, agent type,
  tool catalog), `fakes/` and `testkit/`. The session manager has `handler/`, `service/`, `repo/`, `client/` and `docs/`.
- **The session manager reaches Temporal only through `SessionEngine`** and a name-based contract (`shared/contract.py`),
  so it never imports the executor. Cost: a typo in a name shows up at run time. The workflow and worker are not
  abstracted (there is no second engine to design against).
- **A test enforces the import boundaries,** and was checked with deliberate violations. The executor importing the tool
  service directly is allowed on purpose (it stands in for the network proxy).
- **The API guide is hand-written** (`session_manager/docs/api.md`). Tests fail if it lists a route that does not exist or leaves one out. The OpenAPI description is not committed; the running server serves it at `/openapi.json`.
