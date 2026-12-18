# Agent scheduler

A proof of concept for an agent scheduler and runtime, written in Python on Temporal. It admits agent
sessions, runs each one as a long-lived Temporal workflow, and recovers when a worker dies.

**The promise it is built to prove:** if a worker is killed in the middle of a tool call, the session
carries on from another worker, the old worker can no longer change anything through the tool service, and no tool effect
happens twice.

## Why this slice
It covers the core of agent orchestration, and I wanted to test how far my design holds under real failure: a worker or pod dying mid-tool-call, a node being lost, and a session that waits days for a human. I had not built human-in-the-loop before, so it was also the part I knew least. The slice retires the risk that a session cannot survive a dead worker without repeating a tool effect: every call carries an idempotency key and Temporal's attempt number, stale attempts are rejected, and after a crash the model is told "outcome unknown" instead of a non-idempotent call being repeated. The demos and tests kill and freeze real worker processes and check that exactly one effect happens.

### What I learned
Temporal is a good fit for agent orchestration. It gives durable state, retries, timers and human waits for free, but it doesn't make tool effects safe on its own. Fencing is harder than it looks and cannot cover a worker that freezes after the check, so an effect can land late. Heartbeats matter: Temporal only notices a dead worker in seconds if the activity heartbeats and I set a heartbeat timeout, otherwise it waits for the tool's whole timeout. So the platform helps, but correctness still depends on my own design: idempotency keys, fencing and heartbeats.

### What I would build next
the real sandbox for code tools, since the design's isolation claims (credentials never visible, no network except the proxy) rest on it. I also haven't solved how gRPC and raw TCP calls from sandboxed code get credentials. The proxy can inject into HTTP, but not into those. With more time I'd also run it with a real model, long conversations and many tool calls.

## Run it

You need macOS or Linux, Python 3.13, `make` and `curl`, internet access on the first run (Temporal is
downloaded), and free ports 7233, 8233 and 8000. Run everything from `agent-scheduler-temporal/`.

```
cd agent-scheduler-temporal
python3.13 -m venv .venv && .venv/bin/pip install -r requirements.txt
make test               # unit tests (~80 s)
make demo               # every demo below, one after the other (~5 min)
make servers-stop       # stop what the demos left running
```

To start the servers yourself, use `make servers-start` (pid and logs are in `.run/`).

| Command | What it shows |
|---|---|
| `make demo` | Runs every demo below, keeps going after a failure and lists the failed ones at the end |
| `make demo-single` | One session over HTTP; it finishes and no tool effect happened twice |
| `make demo-hitl` | A session waits for a human, refuses another user's reply (403), finishes after the right user's reply |
| `make demo-reject` / `demo-stop` / `demo-messages` | A human rejects, stops, or sends a message to a waiting session |
| `make demo-kill` | A worker is killed mid tool call; another worker takes the session over (the main promise, ~1 min) |
| `make demo-zombie` | A frozen worker's late write is rejected after another worker finished |
| `make demo-hang` | A tool call never ends; it times out, the model is told, the session carries on |
| `make demo-waiting` | 500 sessions waiting for a human cost nothing; one is answered |
| `make demo-active` | 500 sessions making tool calls at once; all must finish (~1 min) |

### Session log (Postgres, or a local fake)

The conversation lives in the session log: the messages the user sent, each model reply, tool call and result, a human's
answer (design: [docs/database-design.md](docs/database-design.md), DB-3). The model activity reads its context from the log;
the workflow keeps progress only. With `SESSION_LOG_DSN` set the log is Postgres; without it a worker keeps it in a SQLite
file under its data directory (a laptop, not production), and says so in its log.

```
make db-start && make db-migrate    # Postgres in Docker on :5433, then the Alembic migrations
export SESSION_LOG_DSN=postgresql://session_log_app:dev-app-password@localhost:5433/session_log
export SESSION_LOG_KEY=$(python3 -c 'import os,base64;print(base64.b64encode(os.urandom(32)).decode())')
make executor-start
```

Settings (the large-body threshold, retention days, per-tenant overrides) are in `agent_executor/session_log/session_log.toml`; the connection strings and the key are the executor's own environment settings (`agent_executor/config.py`). The session log is part of the agent executor service and is async throughout.
`make purge-session-log` deletes sessions past their retention (set `SESSION_LOG_RETENTION_DSN` to the retention role).
The session-log tests start a throwaway Postgres from the binaries on the machine, or use `TEST_POSTGRES_ADMIN_DSN`.

### Audit trail (optional)

Before each tool call the executor publishes an audit event (who, which agent, session, step, tool, allowed or denied,
the arguments with secrets scrubbed). The event must be acknowledged before the call is made: if the stream stays
down for five tries the call is **not** made and the model is told "audit unavailable" (fail closed). A denied call is
recorded too.

The stream is behind the `AuditPublisher` interface (`audit/publisher.py`). The only implementation so far is a fake that
appends one JSON line per event to a file; turn it on with `make executor-stop; AUDIT_FAKE_FILE=.run/audit.jsonl make executor-start` (stop an
executor that `make servers-start` already started first: `executor-start` leaves a running one alone, and it would keep running unaudited).
Without it the executor runs unaudited and says so in its log; with `AUDIT_REQUIRED=1` (the setting for a real deployment) a worker
without a publisher refuses to start. That check only says a publisher is configured: the file fake is a stand-in, not the replicated
broker the design calls for (DB-1), so a worker using it is not audit-enforcing in the sense the design means. Only a durable broker is.

The **audit writer** (`audit_writer/`) is a separate service: it reads the stream and stores the events in a Postgres audit
database, append-only for its role, each tenant's events hash-chained so a changed or removed row is detectable
(`python -m audit_writer.verify --tenant acme`). It reads and writes in batches and keeps its position in the database
in the same transaction as the events, so a restart never loses or doubles an event, and an event it cannot read is kept
as a dead letter instead of blocking the rest. If it is down, events wait in the stream and no agent is held up.

```
make db-start && make audit-db-migrate     # Postgres on :5434 (Docker), then the Alembic migrations
make audit-partitions                      # the next 14 days' partitions (run daily); a day with none still works
make executor-stop; AUDIT_FAKE_FILE=.run/audit.jsonl make executor-start   # stop a running executor first, or it stays unaudited
make audit-writer-start                    # reads the same file; stop with make audit-writer-stop
```

#### Kafka

The stream can be Kafka instead of the file. The executor's publisher waits for the **broker's acknowledgement** (an idempotent
producer with `acks=all`; `publish` fails after `AUDIT_KAFKA_TIMEOUT_S`, default 10 s, and the call is then refused) and keys events by
tenant and session so one session stays in order. The writer reads the topic and keeps its offsets in Postgres with the events.

```
make kafka-start                           # Kafka (KRaft) in Docker on :9094, and the audit-events topic
export AUDIT_KAFKA_BOOTSTRAP=localhost:9094   # and do NOT set AUDIT_FAKE_FILE: setting both is refused
make executor-stop audit-writer-stop       # a running executor or writer keeps the settings it started with (and stays on the file or unaudited)
make executor-start && make audit-writer-start
TEST_KAFKA_BOOTSTRAP=localhost:9094 make test-kafka    # the tests that need a real broker
```

Settings for a real cluster (TLS, SASL, topic name) are `AUDIT_KAFKA_TOPIC` and `AUDIT_KAFKA_PROPS` (`key=value;key=value`, see
`audit/kafka_config.py`); `python -m audit.kafka_setup --replication 3 --min-insync-replicas 2` makes the topic, since the brokers do
not auto-create it. The writer logs how far behind the stream it is, also while its batches are failing. Alert on that lag, on its error logs, and on the process
exiting (it exits non-zero when events expired before they were stored): the lag figure alone can miss a stalled writer. See
[docs/database-design.md](docs/database-design.md), DB-1 and DB-2.

## What is real and what is faked

**Real**

- The `AgentSession` workflow and its activities.
- Replies and rejections as updates, messages and stop as signals.
- The step cap, the waiting timer, the active-run limit, and continue-as-new.
- Workers as separate OS processes; the tests use a real `SIGKILL`, `SIGSTOP` and `SIGTERM`.
- The session manager API and the per-tenant quota.
- The tool service logic (idempotency keys, fencing, "outcome unknown"), on a real SQLite file.
- The integration tests, including the chaos run.

**Faked**

- The model and llm-gateway: a fixed script per agent.
- The tools (`lookup`, `set_value`, `send_email`, `run_code`) and the network proxy behind them.
- The sandbox controller and the notification service.
- The agent definitions (`agents.json` stands in for agent-crud-service).
- Ingress and auth: the `X-Tenant` and `X-User` headers are trusted.
- Kubernetes: not used; the process boundary stands in for the pod boundary.
- The session log's object store (`LocalBlobStore` writes files; S3 is not wired) and its key (one shared key from the environment, not a KMS).
- Real secret manager, metrics and tracing: none exist.

## Known gaps

- A worker frozen after the fence check can still land its effect late; a real outside API cannot be fenced.
- Workflow version changes are not handled for running sessions: replaying their old history through changed workflow code can fail and stall them.
- Retry budget on deploys: a rolling deploy kills workers, and each kill uses up one of the 5 attempts of a running tool call.
- No backpressure on model calls. This can be fixed with a Temporal activity concurrency limit, using a 429 as the signal to wait.
- The active-run limit counts waiting time, and a tool call already running is not cut off at the deadline.
- Temporal's hard timeout backstop does no cleanup, so a sandbox could be left behind.
- Dead workers use up the retry budget (5 attempts), so a call can be reported as failed though its tool never failed.
- The quota is counted from visibility, so several manager processes could let a few extra sessions in.
- `POST /sessions` has no idempotency key, so a blind retry could start a second session.
- `GET /sessions` has no paging (newest 1000 only).
- The model is shown what fits its context budget (`agent_executor/context/`): the oldest whole steps are dropped, with a marker, and the log keeps everything. An agent with the `read_result` tool is shown large old results as stubs it can read back in parts. When the context nears the budget the early conversation is summarised once and the summary is stored in the log (written by a FAKED model here). The token count is an estimate, and the windows are config, not read from a provider.
- No real sandbox, model, auth, metrics, tracing or audit store, and nothing cleans up old sessions.

## Where I stopped and time spent

Not done:

- Logging, tracing and monitoring
- A real code tool
- A review of the tests
- A code review of the executor and shared folders
- A real Temporal cluster and deployment (several manager pods, Docker, a real database, migrations)
- A real load test
- Data cleanup
- Very long conversations
- Trimming the design document further

My own time, from [time_tracking.md](time_tracking.md). It does not count the time the AI agent spent writing code.

- Requirements discussion: 1 hr 20 min
- Architecture and design discussion / proposal: 3 hr
- Code, review and fixes: 2 hr 45 min
- Documentation, demo prep and cleanup: 1 hr 15 min
- **Total: about 8 hr 20 min**

## More

- [docs/poc-details.md](docs/poc-details.md): the full gap list, measurements, and how this code differs from the design.
- [DESIGN.pdf](DESIGN.pdf): the design.
- [AI_LOG.md](AI_LOG.md): how AI was used.
