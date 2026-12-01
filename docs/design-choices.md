# Design choices: agent-scheduler-temporal

Implementation choices only. Services, why Temporal, and the flows are in
[service-architecture.md](../docs/service-architecture.md); entities are in the ERD.
Each entry: what was chosen, what was rejected. Numbers in the text are ASSUMPTIONS, not tuned.

## Tool service (fencing and idempotency)

- **Plain Python class over a SQLite file, shared by several worker processes.** Rejected: HTTP (nothing needs it yet).
- **Check-and-write in `BEGIN IMMEDIATE`, one connection per call.** Makes fencing and the started marker atomic across
  processes. Rejected: Python locks (do not span processes).
- **Two transactions per call, tool runs between them.** The marker is committed before the tool runs, so a kill
  mid-run leaves "outcome unknown". Rejected: one transaction (no marker would survive a crash).
- **Stale attempts are refused** (`attempt < highest` raises `StaleAttempt`; equal is allowed so a repeat is not mistaken
  for a zombie). Rejected: last-writer-wins.
- **Idempotent fake tools dedupe in the ledger by key.** Models a backend that honours the key. Rejected: a UNIQUE
  constraint (the "no duplicate effects" invariant would be true by construction and could never fail).
- **A tool error is a result, not an exception.** `ToolFailure` is stored as `status: error` and the model reads it; a
  retry after a crash gets the same stored answer. Any other exception is infrastructure and is retried.
- **Tool metadata is a shared catalog** (`shared/tool_catalog.py`) used by the agent repo and the tool service. The tool
  service keeps its own idempotent flag and never trusts the caller's.

## Workflow and activities

- **Grant check inside the workflow, no activity.** The agent version is workflow input, so it is a data lookup.
- **Attempt = `activity.info().attempt`.** Temporal persists it, including across worker death. Rejected: own counter.
- **Stale attempt is a non-retryable error** (retrying can never succeed). Unknown model action or unknown tool fails the
  session for the same reason.
- **Infrastructure retries stop at 5 attempts.** Then an idempotent tool is reported as `error` (safe to retry later) and a
  non-idempotent one as `outcome unknown`. Attempts lost to a dead worker count against the 5 (README gap).
- **Signal and update handlers only record state; the loop acts at the step boundary.** So a tool call in flight is never
  interrupted. `open_step` is set before the notification activity so an early reply is kept.
- **Workflow state is restored in `@workflow.init`, not `run()`.** A signal can arrive before `run()` (signal-with-start,
  continue-as-new); `run()` used to wipe a message id just recorded. Found by review; a test failed before the fix.
- **Blocking SQLite calls run in threads** (`asyncio.to_thread`) so heartbeats keep flowing. One transaction per call in
  the fake sandbox.
- **Counters live in the workflow and count logical calls** (a retried call counts once), carried through
  continue-as-new. Rejected: counting attempts in the tool service; search attributes (a second copy).
- **The workflow result is small and fixed** (status, steps, counters). The history is a `history` query, which needs a
  live worker. Rejected: history in the result (grows with the session, must fit one payload).

## Human interaction

- **Reply and reject are Temporal updates with a validator; message and stop are signals.** The API learns at once if a
  reply was taken: 202, 409 (wrong step or already answered), 410 (session over), 503 (no worker). Rejected: query then
  signal (a gap, and a dropped signal looked accepted).
- **Reject ends the session as `rejected`.** First of reply and reject for a step wins.
- **`SessionStatus` names how a session ended** (finished, step_cap, stopped, expired, rejected, timed_out, failed).
  `step_cap` is its own status so the backstop is visible.
- **Ingress is faked with `X-Tenant` / `X-User` headers.** ASSUMPTION: a real ingress sets them. Only the starting user
  may reply, reject, message or stop; any user of the tenant may read status. Another tenant's session answers 404, never
  403. Tenant and user ids are `[A-Za-z0-9_.-]{1,64}` (they go into visibility queries and workflow ids).
- **Message de-duplication by client-chosen `message_id`** held in workflow state.
- **Queries are bounded (5 s) and answer 503 / `null`** when no worker is running; never reported as zero.

## Quota and admission

- **The manager keeps no state.** Tenant and starter are search attributes on the workflow; admission counts running
  workflows through visibility. Rejected: an ownership table (two sources of truth that disagree after an ambiguous start).
- **Admission is serialised per tenant inside a process,** and `start` waits for visibility (up to 5 s) because
  visibility is asynchronous; without the wait a second start was admitted past the limit. Cross-process admission is open
  (README).
- **An ambiguous start failure leaves everything in place** and the API answers 202 with `status: unknown`; `GET` then
  says `running` or 404. Rejected: rollback or retry (could delete or double-start a real session).

## Timers and limits

- **Active-run limit is enforced inside the workflow,** checked at each step boundary, and it caps each human wait. The
  execution timeout is a backstop at limit + 1 h, so the sandbox is still stopped. Waiting time counts toward the limit
  (a lifetime limit; "active time only" would need a second clock). A tool call in flight can run past the deadline.
- **`wait_expiry_s` must be below `active_limit_s`** (enforced by `AgentVersion`). Defaults: wait 3 days, session 7 days.
- **Continue-as-new** after `continue_after_steps` steps or when Temporal suggests it. Step numbers continue so
  idempotency keys stay unique; the sandbox is kept.

## Crash handling

- **Heartbeats from the event loop while the tool runs in a thread** (timeout 3 s, interval 1 s).
- **Sticky-queue timeout 2 s.** Crash tests took 14.5 s with the default and 6.5 s with 2 s.
- **Graceful shutdown 30 s** on SIGTERM so a running tool call finishes (matches the slowest fake tool). A longer call is
  cancelled and ends as "outcome unknown" with one effect.
- **Fault injection by environment variables** (`tool_service/fault.py`) to kill or freeze a worker at a named point.
  Rejected: outside kills only (cannot hit "after the effect, before the result").
- **Zombies are tested with SIGSTOP/SIGCONT;** the test asserts every zombie attempt is lower than the winner and was
  rejected, not an exact list. A worker frozen after the fence check needed no fix (one effect). Rejected: re-checking the
  attempt in the effect's transaction (a real external API cannot be fenced).
- **Sandbox recreated** is detected in the workflow; the model sees a system message.

## Tests and measurements

- **Chaos uses SIGKILL only,** and checks it is not vacuous (at least 2 kills, one retried tool call). The invariant
  checker has its own tests that feed it broken states.
- **Environment per test** (a left-over session stalls time skipping). Manager and API tests run on the dev server in
  real time with a unique tenant each; timer tests start the workflow directly on the time-skipping server, which has no
  custom search attributes.
- **Benchmark numbers are printed by the script,** never written by hand. One machine, everything shared.

## Structure

- **One folder per service** (`session_manager`, `agent_executor`, `tool_service`) plus `shared/` (contract, agent type,
  tool catalog), `fakes/` and `testkit/`. The session manager has `handler/`, `service/`, `repo/`, `client/`, `docs/`.
- **The session manager reaches Temporal only through `SessionEngine`** and a name-based shared contract
  (`shared/contract.py`), so it never imports the executor. Cost: a typo in a name shows up at run time. The workflow and
  worker are not abstracted (no second engine to design against).
- **An import-table test enforces the boundaries** and was checked with deliberate violations. The executor importing the
  tool service in-process is allowed on purpose (it stands in for the network proxy).
- **`docs/openapi.json` is generated** (`make docs`); tests fail if it is stale or the hand-written guide drifts.
