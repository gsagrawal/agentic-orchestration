# Design choices: agent-scheduler-temporal

Running list. Each entry: what I chose, what I rejected.

## Step 1: tool service

1. **Everything lives in `agent-scheduler-temporal/`, a self-contained folder** (own Makefile, pyproject
   and tests; it first had one package, `agent_scheduler_temporal`, which decision 78 split into a folder per
   service). Rejected: spreading it over the repository root (the repository is about to hold other
   components and docs).
2. **Plain Python class over a SQLite file, not an HTTP service yet.** Several worker processes
   share the file. Rejected: HTTP now (no step needs it before the activities exist).
3. **Check-and-write inside `BEGIN IMMEDIATE`, one connection per call.** Makes fencing and the
   started marker atomic across processes. Rejected: Python-level locks (do not span processes).
4. **Two transactions per call, tool runs between them.** The marker is committed before the tool
   runs, so a kill during the run leaves a marker. Rejected: one transaction (no marker would
   survive a crash, defeating "outcome unknown").
5. **A result is refused if a newer attempt has taken over (`StaleAttempt` on record).** A zombie
   that finishes late cannot overwrite. Rejected: last-writer-wins.
6. **Equal attempt is allowed** (`attempt >= highest`), so a repeated call of the same attempt
   is not mistaken for a zombie. Rejected: strictly-greater (would reject legitimate repeats).
7. **Idempotent fake tools dedupe in the ledger by key (`record_once`).** This models a backend
   that honours the idempotency key; the ledger then shows what really happened. Rejected:
   a UNIQUE constraint on the ledger (would make the "no duplicate effects" invariant true by
   construction, so it could never fail).
8. **Tool metadata is a `ToolSpec` dataclass (type, idempotent, timeout, grant).** Grants and
   timeouts are not enforced by the tool service; the activity and workflow will use them later.

## Steps 2-3: workflow, activities, worker

9. **Grant check inside the workflow, no activity.** The agent version is workflow input, so the
   check is deterministic data lookup. Rejected: an activity per check (extra round trip, no gain).
10. **Tool metadata in two places on purpose:** the workflow uses type/timeout/grant from the
    agent version; the tool service uses its own idempotent flag. The tool service is the one that
    acts on idempotency, so it must not trust the caller. Rejected: sending the flag in the call.
11. **Attempt = `activity.info().attempt`.** Temporal persists it and raises it on every retry,
    including after a worker death. Rejected: own counter (would need storage).
12. **A stale attempt is a non-retryable error.** A fenced attempt can never succeed by retrying.
13. **Unbounded retries with capped backoff for activities.** Tool calls are at-least-once; the
    active-run limit (step 7) is what bounds a stuck session. Rejected: max attempts (would fail
    sessions on a long outage).
14. **Blocking tool service runs via `asyncio.to_thread`.** Rejected: sync activity with a thread
    pool (more worker config for no gain at this size).
15. **Scripted model reads the step number only.** Keeps it deterministic. Rejected: a model that
    inspects history (not needed until step 6 asks for the model's input to be checked).
16. **`finally` stops the sandbox.** Does not yet handle workflow cancellation; revisited with the
    stop signal (step 5).
17. **An unknown model action, or a tool the service has no metadata for, fails the session** (non
    retryable error). Both are data errors; a plain exception would make Temporal retry forever.

## Steps 4-5: session manager, signals, API

18. **Quota counts running sessions, and a slot is freed lazily.** At admission the manager asks
    Temporal which of the tenant's "active" rows have closed, then counts. Bounded by the quota.
    Rejected: an activity at the end of the workflow that writes to the manager's table (couples the
    workflow to the manager, and a timed-out workflow would never run it).
19. **Check and insert in one `BEGIN IMMEDIATE` transaction.** Two concurrent starts cannot both
    take the last slot. Rejected: check then insert (race).
20. **Ingress is faked by trusting `X-Tenant` / `X-User` headers.** ASSUMPTION: a real ingress sets
    them after authenticating. "Responder" = only the user who started the session (ASSUMPTION; a
    real system would have a responders list). The same user check covers reply, message and stop.
21. **Another tenant's session answers 404, not 403.** It must not reveal that the id exists.
22. **API codes:** unknown or other tenant 404, wrong user 403, ended session 410 ("gone"),
    reply for a step that is not open 409, accepted 202. A reply for the wrong step is refused at the
    API *and* dropped by the workflow, because the step can close between the API's check and its signal.
23. **Signal handlers only record state; the loop acts at the step boundary.** That is what makes
    "a tool call in flight is never interrupted" true by construction. Rejected: acting inside the
    handler (would race with the loop).
24. **`open_step` is set before the notification activity.** A reply that arrives while the
    notification is still being sent is kept, not lost. Rejected: set it after (reply lost in the gap).
25. **Message de-duplication is by a client-chosen `message_id` held in workflow state** and carried
    across continue-as-new.
26. **Stop while waiting for a human ends the session at once** (the wait is a step boundary).

## Step 6: crash handling

27. **Heartbeats from the event loop while the tool runs in a thread.** Heartbeat timeout 3 s,
    interval 1 s: ASSUMPTIONS for tests, not tuned. Rejected: no heartbeats (a dead worker would be
    noticed only at the tool's start-to-close timeout, 10-30 s here).
28. **Fault injection through environment variables** (`tool_service/fault.py`): the worker process kills or
    freezes itself at a named point, once. Rejected: only killing from outside (cannot hit "after the
    effect, before the result" reliably). Both are tested: the outside `kill -9` while the tool service
    shows the call started, and the hooks for the exact points.
29. **Sticky-queue timeout set to 2 s in the worker.** Measured on the first crash tests: each took
    about 14.5 s of wall time with the SDK default (10 s) and about 6.5 s with 2 s. After a worker
    dies, the next workflow task for a session it cached waits that long on its private queue.
    Trade-off: a briefly slow worker loses its cache sooner.
30. **The zombie test uses SIGSTOP/SIGCONT.** The frozen worker's pending poll is also handed the
    retry (and cannot run it), so the zombie is typically fenced twice (attempts 1 and 2) before
    attempt 3 does the work. The test asserts "every zombie attempt is lower than the winner and was
    rejected", not an exact list.
31. **"Sandbox recreated" is detected in the workflow**, by remembering that a sandbox was created
    before and `ensure_sandbox` now reports `created=True`. The model sees a system message.

## Step 7: timers and caps

32. **Active-run limit = workflow execution timeout, as specified, but it is a lifetime limit.**
    Temporal counts it from the session's start, including time waiting for a human and across
    continue-as-new. So `wait_expiry_s` must be below `active_limit_s` or the wait cannot expire.
    This is a real tension in decision 9; flagged, not redesigned.
33. **A session stopped by the execution timeout runs no cleanup**, so its sandbox is not stopped by
    the workflow. A real sandbox controller has its own deadline as a hard kill (architecture doc);
    here the fake would leak. See gaps in the README.
34. **Continue-as-new at a step boundary after `continue_after_steps` steps in one run**, carrying
    history, step number, message ids and sandbox flags. The sandbox is kept (the `finally` skips
    `stop_sandbox` when continuing). Step numbers continue, so idempotency keys stay unique.
35. **Test environment per test.** A session left running by one test stalls time skipping in all
    later tests on a shared server (found when a quota test left workerless sessions). Cost: a few
    hundred ms per test.
36. **Time skipping unlocks only for the handle `start_workflow` returned.** Tests that start
    through the manager skip time explicitly with `env.sleep`.

## Step 8: chaos and measurements

37. **Chaos uses SIGKILL only.** A killed process cannot act after the kill. Zombies (SIGSTOP) are
    tested separately, in the one window the fence covers (see gaps).
38. **The chaos test checks it is not vacuous:** at least 2 kills and at least one tool call that
    needed a second attempt. A first version with short tool calls passed with zero retries.
39. **The invariant checker has its own tests that feed it broken states** (duplicate effect,
    unrecorded effect, wrong "ok", leaked sandbox...), so it is known to be able to fail.
40. **Benchmark numbers are printed by the script from the run that produced them.** One machine,
    everything shared (dev server, workers, client). No numbers are written by hand.

## Review round 1

41. **Quota rows whose workflow never started are released**, not treated as an error. The manager
    can die between inserting the row and starting the workflow; `describe` then says NOT_FOUND.
42. **A query to a session is bounded (5 s default) and answers 503.** A query is answered by a
    worker; with none running it would wait. Signals and `describe` are answered by the server and
    are not bounded.
43. **Continue-as-new also fires when Temporal suggests it** (`is_continue_as_new_suggested`), not
    only at our own `continue_after_steps`. The suggestion needs no invented threshold. Not covered
    by a test: reaching it needs a very long history.
44. **Blocking SQLite calls in activities run in threads.** The sandbox, notifier and tool service
    each held the event loop (and the heartbeat) while waiting for a lock.
45. **The fake sandbox uses one transaction per call** (it had a read-then-write race and leaked
    connections).
46. **The scripted model records what it was shown only on request** (`record=True`, tests). A
    long-lived worker would otherwise keep every request in memory.
47. **The HTTP server is a runnable module** (`session_manager/main.py`) and has an integration test. Before, the
    API was only reachable through the test client.
48. **Worker handles SIGTERM and SIGINT.** (Corrected in 59: this first version stopped polling but
    cancelled the running tool call at once, which was not a clean shutdown.) `kill -9` is still what
    the crash tests use.
49. **Requirements are pinned to the versions the tests ran with.**

## Engine interface

50. **The session manager reaches Temporal only through `SessionEngine`** (`session_manager/service/engine.py`, six methods),
    implemented by `TemporalClient`. You may later replace Temporal with an API call or a message
    queue on the manager side. Rejected: using the Temporal client directly in the manager (every
    quota and authorisation path would carry Temporal types and errors). Temporal-only details moved
    into the adapter: the active-run limit as the workflow execution timeout, the query timeout, the
    NOT_FOUND-to-status mapping.
51. **The interface covers the manager side only.** The workflow, activities and worker are the
    Temporal-specific part; abstracting them would mean designing a second engine we do not have.
    Rejected: a workflow-engine abstraction layer (speculative, and it would blur the guarantees
    that depend on Temporal's retries, attempt numbers and replay).
52. **The interface states its contract in prose** (engine.py): delivery of reply, message and stop
    is at-least-once and may be late or repeated; the session, not the engine, drops what is not
    for its open step. Another engine must behave the same way.
53. **`session_id` is the only handle the manager keeps.** It does not hold workflow objects.
54. **The manager-facing agent type is in its own module (`shared/agent.py`), apart from the executor's data
    (`agent_executor/models.py`).** `AgentVersion` and `ToolSpec` moved there; the executor's `models.py` keeps
    only what the workflow and activities pass around. Rejected: one shared `models.py` (the manager would
    import a module that also defines workflow inputs, signals and state). Decision 80 goes one step further.
55. **`continue_after_steps` moved from the agent to the engine.** It tunes how the executor manages
    history, not what the agent is, so `TemporalClient(continue_after_steps=...)` supplies it in the
    workflow input. Limits the manager enforces at admission (`step_cap`, `wait_expiry_s`,
    `active_limit_s`) stay on the agent, as in the architecture doc. The faked model's `script` and
    `loop` stay on the agent too: they stand in for the agent's model definition.
56. **An import-graph test enforces the boundary** (`tests/architecture/test_boundaries.py`), rather than a convention.
    It parses imports, not text, follows chains inside the package, and reports the chain that leaks.
    It was checked by adding a forbidden import and seeing it fail. Rejected: a code-review rule only.

## Review round 3 (whole implementation)

57. **Workflow state is restored in `@workflow.init`, not in `run()`.** A signal can be processed
    before `run()` starts (signal-with-start, or right after a continue-as-new). `run()` used to
    replace the message-id set, forgetting an id a signal had just recorded, so a repeat of that
    message got through. Found by reading the code; a test with signal-with-start failed before the
    fix and passes after.

## Gap closing (after review round 3)

58. **A worker frozen after the fence check is tested, and needed no fix.** Both tool kinds end
    with exactly one effect. The test pins the late landing as well (effect count 0 while the
    worker is frozen, 1 after it resumes), so the behaviour is documented, not just allowed.
    Rejected: re-checking the attempt inside the effect's own transaction (the fake ledger could do
    it, but a real external API cannot be fenced, so the test would pass for a reason that does not
    hold in production).
59. **The worker has a graceful shutdown period (30 s, `--graceful-shutdown`).** On SIGTERM it stops
    taking tasks and lets the running tool call finish. Before this, the call was cancelled and
    retried: attempt 2, and "outcome unknown" for a non-idempotent tool, with no duplicate effect but
    needless uncertainty. Tests: the call finishes (one attempt, status ok, clean exit) for both tool
    kinds; and, as the limit, a call longer than the grace period is cancelled, retried, and ends as
    "outcome unknown" with exactly one effect (the cancelled thread cannot be interrupted, so it still
    lands before the process exits). 30 s is an ASSUMPTION matching the slowest fake tool (`run_code`);
    whatever stops the process (a pod's termination grace period) must allow at least that long.
60. **Timer defaults: a wait may last 3 days, the session 7 days, and the relation is enforced.** The
    old defaults (wait 1 day, limit 1 hour) meant any human wait over an hour ended as TIMED_OUT, found
    by a test that waited two days. `AgentVersion` now refuses `wait_expiry_s >= active_limit_s`, so
    the footgun cannot be configured. The numbers are ASSUMPTIONS. Rejected: implementing the limit as
    "active time only" (accumulating non-waiting time in the workflow): it would be the truer meaning
    of "active-run limit", but decision 9 names the execution timeout and a second, parallel clock is
    more to maintain; the lifetime semantics are documented instead. The agent store no longer repeats
    the defaults (it had its own copy, which kept the old values after the change).
61. **Human reject ends the session as `rejected`** (`POST /sessions/{id}/rejections`, a `reject`
    signal). The architecture doc says an explicit reject ends it. It has the same rules as a reply:
    only the open step, same tenant and responder checks, 409 / 410 / 503. The first of reply and
    reject for a step wins and the other is ignored inside the workflow, because both can be in
    flight at once. Rejected: reject as a kind of stop (stop is checked at any step boundary and has
    no step; a rejection answers one specific question and is recorded in the history with its
    reason). A reject is not retried or turned into a model-visible message: the session is over.
62. **`SessionStatus` names how a session ended, and `status()` is the one engine call for it.** It
    replaces the old running/ended/not-found split. Temporal maps like this: a workflow that returned
    gets its `SessionResult.status` (finished, step_cap, stopped, expired, rejected); FAILED, TIMED_OUT
    stay as they are; CANCELED is `stopped`; TERMINATED (an operator) is `failed`. Reading the result of
    a completed workflow is a history read and needs no worker. Rejected: a second engine method for the
    detailed status (two calls that must agree).
63. **`step_cap` is reported as its own status**, a seventh beyond the six asked for. Folding it into
    `stopped` would hide that the session hit its backstop; into `finished`, that it did not finish.
64. **Any user of the tenant may read a session's status; only the starting user may act on it.**
    ASSUMPTION: reading is low risk inside one tenant. Another tenant's session answers 404, never 403.
    If the manager has a record but the engine lost the session the API says 502 (not the caller's fault).
65. **Counters live in the workflow and count logical calls.** `model_calls` (one per step), `tool_calls`
    (sent to the tool service), `tool_denied`, `tool_outcome_unknown`, and `tool_calls_by_tool`. A call
    retried on another worker is still one call, so the number matches what the model experienced, and
    the crash tests assert it (a retried tool call counts once). They are carried through
    continue-as-new, readable by a query while the session runs, and returned in the final result.
    Rejected: counting attempts inside the tool service (that mixes "what the agent did" with "what
    Temporal had to redo", and cannot count a denied call, which never reaches the service) and
    search attributes (a second copy to keep in step).
66. **The status endpoint reads counters with a bounded query and returns `null` if it times out.** A
    query is answered by a worker (by replay if the session already ended), so with none running the
    answer would not come. The status itself comes from the server and is always returned. `null`
    means "cannot answer now", never zero. Counters of a failed or timed-out session are read the
    same way and tested for timed out.

## Review round 4 (the seven items)

67. **Reply and reject are Temporal updates with a validator; message and stop stay signals.** The
    validator refuses the update unless the step is the one waiting for a human and nothing has
    answered it, so the API answers at once: accepted (202), wrong step or already answered (409),
    session over (410), no worker to run the validator (503, bounded wait). A refused update writes
    nothing to the history. Before, the manager asked the session with a query and then sent a
    signal: two calls, a gap between them, and a signal the session dropped looked accepted (a
    duplicate reply got 202 and nothing happened). Rejected: keeping signals and tightening the
    check (cannot be made atomic); an update without a validator (the refusal would be recorded in
    every session's history). Two things found by probing, not assumed: with this SDK `start_update`
    returns before the verdict (the rejection appears when the result is awaited), so the engine uses
    `execute_update`; and an update to a finished workflow is a NOT_FOUND error on both servers.
    A duplicate answer now gets 409 (or 410 if the first answer already ended the session).
    `SessionEngine.open_step` is gone: nothing needs it, and its answer could be stale at once.
68. **The manager keeps no state: quota and ownership live on the workflows.** Each workflow carries
    two search attributes, `TenantId` (what the quota counts) and `StartedBy` (who may reply, reject,
    message and stop). Admission counts the tenant's running workflows through the visibility API; the
    responder check reads `StartedBy` from `describe`. The SQLite table is gone. Rejected: keeping a
    small ownership table and counting only the quota in visibility (two sources of truth that can
    disagree after a failed or ambiguous start, which was exactly the bug class item 3 is about);
    counting with a Temporal query (needs a worker per workflow).
69. **Admission is one step per tenant inside a process, and `start` waits for visibility.** A lock per
    tenant covers "count, then start". `TemporalClient.start` then waits (up to 5 s, polling every
    20 ms) until a count by workflow id finds the new session, because visibility is asynchronous:
    without that wait a sequential second start counted 0 and was admitted past the limit (seen in a
    flaky test, not assumed). Cross-process admission and a slower store remain open, in the README.
70. **Tenant and user ids are restricted to `[A-Za-z0-9_.-]{1,64}`.** They go into a visibility query
    and into workflow ids, so a quote or space could change the query. Refused with 422 at the API,
    and again in the engine and manager. Tested with a query-altering tenant.
71. **Manager and API tests run on the dev server in real time; timer tests start the workflow
    directly on the time-skipping server.** The time-skipping server has no custom search attributes
    (probed: "search attribute TenantId is not defined"). Short real timers (a 2 s waiting timer,
    a 5 s limit) replace skipped time in the API tests; the multi-day and lifetime tests still skip
    time, at workflow level, answering through the update. Each test uses a unique tenant, because the
    dev server is shared and a workerless session keeps counting for its tenant.
72. **"Ends by crash" means a workflow that fails** (its model asks for an action that does not
    exist), reported as `failed`. A worker crash does not end a session, it resumes elsewhere (that is
    what the crash tests show). The slot test covers finish, stop, expiry and failure.
73. **An ambiguous start failure leaves everything in place and tells the client.** The Temporal adapter
    raises `StartOutcomeUnknown(session_id)` for errors after which the server may have applied the
    request (deadline exceeded, unavailable, cancelled, unknown, internal, aborted, or a timeout), and a
    plain error for definite refusals (invalid argument, permission denied). The API answers `202` with
    the session id and `status: unknown`; `GET /sessions/{id}` then says `running` or `404`. Because
    quota and ownership are on the workflow (68), a session that did start counts and is reachable with
    no record to repair. A failure after the server accepted the start (the wait for visibility) cannot
    make `start` fail. Cancellation of the request (a client that gives up) is not swallowed: it
    propagates, the lock is released, and the session stays. Rejected: deleting or rolling back on any
    error (it removes the record of a session that exists); retrying the start inside the manager
    (without an idempotency key it could start two). Tested for a lost response, a timeout and a
    cancelled request against the real server, and for the error classification with a stub client.
74. **The active-run limit is enforced inside the workflow; the execution timeout is a longer backstop.**
    The workflow records its start time once (carried through continue-as-new, so a new run does not get
    a new limit), checks the deadline at every step boundary, and caps each human wait at the time left;
    when the limit is what ends a wait the session is `timed_out`, not `expired`, and no expiry is
    recorded. It ends through the normal `finally`, so the sandbox is stopped. Before, Temporal's
    execution timeout was the limit: it killed the workflow without running anything, leaving the
    sandbox behind. The engine now sets the execution timeout to the limit plus one hour
    (`backstop_margin_s`, an ASSUMPTION), so it only fires when the workflow cannot run its own check.
    Waiting time still counts toward the limit (decision 9 asked for a lifetime-style limit; making it
    "active time only" would need a second clock). A tool call in flight is not interrupted (decision 8),
    so a session can end slightly after its deadline. The pair check from 60 stays: a wait longer than
    the whole session could never expire. Rejected: a Temporal timer that cancels the workflow
    (cancellation has to be handled everywhere, and an in-flight tool call would be cut off).
75. **The workflow result is status, steps, continued and counters; the history is a query.** The status
    endpoint used to read the whole result, which included every message of the session: a cost that
    grows with the session, and a result that must fit in one payload or the workflow cannot complete.
    The result is now a fixed small size (a test with about a megabyte of history gets a result under
    2 KB, and the status endpoint answers from it). The history is available through the workflow's
    `history` query for debugging and tests, which needs a live worker. Rejected: keeping the history in
    the result and reading status another way (describe cannot tell how a completed workflow ended);
    search attributes or a memo set at the end (a second copy of the ending, and the time-skipping
    server has no custom search attributes); a Temporal query for status (needs a worker per session).
    Consequence for tests: they read the history with `outcome(handle)` while a worker runs, and the
    chaos harness reads each history before it stops its workers.
76. **A tool error is a result; only infrastructure errors are retried.** A tool that fails because of its
    arguments or because the tool itself broke raises `ToolFailure`; the tool service stores it as the
    call's result (`status: error`, with the reason) and the model reads it like any result. It is not
    an exception, so Temporal does not retry it, and a retry after a crash gets the same stored answer
    instead of running the tool again. Any other exception out of a tool is infrastructure and is
    retried. Before, every failure was retried without limit, including a call that could never
    succeed. Rejected: retrying everything (a call with bad arguments retries forever); retrying
    nothing (a locked database would end a session); letting the model see the exception text of
    infrastructure errors (it cannot act on it).
77. **Infrastructure retries stop at 5 attempts, and what the model is told depends on the tool.** When
    the attempts run out the workflow cannot tell whether any of them got through. An idempotent tool is
    reported as `error` ("not run, the infrastructure failed after 5 attempts"): trying again later is
    safe. A non-idempotent tool is reported as `outcome unknown`, the safe answer when it cannot know,
    even if nothing was ever recorded. There is a second path to the same answer: if the failure came
    after the started marker, the next attempt of a non-idempotent tool already says "outcome unknown"
    (decision 5) without using the whole budget. A non-retryable error (an unknown tool) still fails the
    session. Tested: tool errors of both kinds for an idempotent and a non-idempotent tool (one attempt,
    no effect, the session goes on); a transient failure that recovers; a failure after the marker; and
    a service that cannot be reached at all, for both tool kinds. 5 is an ASSUMPTION; attempts lost to a
    dead worker count against it (README gap).

## Folder structure (one folder per service)

78. **One top-level folder per service: `session_manager/`, `agent_executor/`, `tool_service/`,** plus
    `shared/` (what they must agree on), `fakes/` (stand-ins for services that are not built) and `testkit/`
    (test support). Before, one flat package held everything, so the services were only a convention.
    The folders are the deployable units: each can move to its own repository or image with only `shared/`
    to bring along. Rejected: keeping one flat package; nesting the folders inside one namespace package
    (longer imports and the service boundary is less visible). The generic names `shared` and `fakes` could
    clash with an installed package; the project runs from its own folder, so its modules win.
79. **The session manager has layers: `handler/`, `service/`, `repo/`, `client/`, `docs/`.** The handler turns
    HTTP into service calls and service errors into status codes, and holds no rules. The service holds the
    rules (admission, quota, who may act). The repo is where agent definitions come from (`AgentRepo`, a JSON
    file standing in for the agent-crud-service). The client is `TemporalClient`, the only code that touches
    Temporal. The manager has no database, so the repo is about agent definitions, not sessions: the engine
    is the one source of truth for sessions (decision 68). Rejected: a session repository (it would be a
    second copy that can disagree with Temporal).
80. **A shared contract, `shared/contract.py`, so the client never imports the executor.** It holds the
    workflow, update, signal and query names, the task queue, and the data that crosses (`SessionInput`,
    `SessionResult`, `Counters`, the update and signal payloads). The workflow binds its handlers to these
    names (`@workflow.update(name=UPDATE_REPLY)`), and `TemporalClient` calls by name. Before, the client
    imported the executor's `AgentSession` class, so a service that should be independent depended on the
    other's code. The cost: calls by name lose static checking, so a typo shows up at run time. The whole
    API test suite goes through these names, and the contract is the only place they are written.
    Rejected: the client importing the workflow class (simple, but couples the services).
81. **The tool metadata is a shared catalog, `shared/tool_catalog.py`.** The session manager's agent repo
    needs each tool's type, idempotent flag, timeout and grant to build an agent, and the tool service needs
    the same to treat a call. Rejected: the manager importing the tool service's fake tools (a dependency on
    another service's internals); copying the table (it would drift).
82. **`TemporalEngine` is now `TemporalClient`** and lives in `session_manager/client/`. The interface it
    implements is still `SessionEngine`, in `session_manager/service/`: the service depends on the
    interface, and only `client/` and `main.py` know the Temporal version.
83. **The boundary test is a table of what each layer may import,** not a list of forbidden modules. A new
    import outside the table fails and names the module and the import; a second test fails if a module
    has no rule at all, so new folders cannot slip through. Checked by adding three deliberate violations
    (the handler importing the contract, the service importing `temporalio`, the executor importing the
    session manager); each failed. The fake model also had to change: it imported an executor type only
    for a type hint, which the table would have refused.
84. **The executor still imports the tool service in-process.** The tool service stands in for the network
    proxy, which a real executor would call over HTTP, so this is allowed in the table with that reason. It
    is the one place where a service reaches into another. The session manager and the executor do not.
85. **`docs/` has a hand-written guide and a generated file.** `api.md` is for people; `openapi.json` is
    produced from the routes (`make docs`). Tests fail if the generated file is stale, if a route is missing
    from the guide, or if the guide names a route that does not exist (each checked by breaking it).
    Rejected: a hand-written guide alone (it drifts silently).
86. **Tests are in a folder per service,** with `architecture/` for the import rules. The test folders are
    packages, so two files may share a name without clashing.
