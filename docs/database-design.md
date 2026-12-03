# Database Design: Session Log and Audit Store

Status: **draft / proposed.** Nothing here is final except where a call is marked *decided*.
Source for scale: [DESIGN.pdf](../DESIGN.pdf) (Scale; Scaling and cost) and [problem-statement.md](problem-statement.md).
Numbers marked **(est.)** are my estimates, not measurements, and are not in DESIGN.pdf.

Scope: the **session log** (executor's working record) and the **audit store** (compliance record).
Temporal persistence, the agent-crud database, usage rollups, the object store and the trace store are
listed for completeness but are not designed here.

---

## 1. Scale requirements

### 1.1 Inputs from DESIGN.pdf

| Input | Value | Source |
|---|---|---|
| Agents | ~1000 (hundreds active at once) | Scale |
| Tool-call rate | ~170 calls/s (10k/min) | Scale |
| Headroom | 10x, so ~1,700 calls/s | Scale |
| Temporal events | ~10 per loop step: ~1,700 events/s, ~17,000/s at 10x | Scaling and cost |
| Audit entries | one append-only entry per call, attributed to agent, tenant, user | Requirements, tool call path |
| Audit query | "show me every command agent X ran last Tuesday" | Requirements |
| Audit rules | append-only, credential names only, responses scrubbed, per-tenant isolation; **retention deferred** | Data security, Future work |
| Session log rules | tenant-isolated, read and written only by agent-executor | Data security |

### 1.2 Derived load (est.)

Upper bound: sustained peak, 24/7. Real average load will be lower.

| Metric | 1x | 10x | Assumption |
|---|---|---|---|
| Audit writes/s | ~500 | ~5,000 | 3 entries per call: executor [log 1], proxy [log 2], sandbox exec [log 3] |
| Audit entries/day | ~43M | ~430M | 500/s x 86,400 |
| Audit raw size/day | ~43 GB | ~430 GB | ~1 KB per entry |
| Audit, 90-day hot tier | ~4 TB raw | ~40 TB raw | columnar compression of 5-10x gives ~0.5-0.8 TB at 1x |
| Audit, 7-year cold tier | ~110 TB raw | ~1.1 PB raw | compressed Parquet is much smaller |
| Session log writes/s | ~500 | ~5,000 | ~3 entries per step: model reply, tool call, result |
| Session log payload | ~5 MB/s (~430 GB/day) | ~50 MB/s | ~10 KB average entry (model messages, tool output) |

### 1.3 Access patterns

| | Session log | Audit store |
|---|---|---|
| Write | append by `(session_id, seq)` | append, high volume, stream |
| Read | by `session_id`, in order, on resume or debug | by tenant + agent/user/session + time range; occasional full-tenant export |
| Reader | agent-executor only | auditors, security, support; never the agent |
| Mutation | none after write (delete at retention) | none ever (append-only, tamper-evident) |
| Isolation | per tenant | per tenant, strict |
| Retention | short: resume and debug window (open) | long: see section 2 |

### 1.3a Session log vs audit log

The two overlap in content but differ in purpose, reader and guarantees.

| | Session log | Audit log |
|---|---|---|
| Purpose | Let the agent continue: resume, replay, debug | Prove who did what: compliance and security |
| Content | Full content: model messages, tool arguments and outputs | Metadata: tenant, agent, user, session, step, tool or command, decision (allowed/denied), outcome, credential name. No response bodies |
| Size per entry | Large (~10 KB, est.) | Small (~1 KB, est.) |
| Written by | Executor only | Executor, proxy and sandbox exec log |
| Read by | Executor only | Auditors, security |
| Mutable | Deleted when retention ends | Never |
| Retention | Short | Long |

"Show me every command agent X ran last Tuesday" is an **audit** query. The session log cannot answer it
reliably: sandbox code calls the proxy directly and never passes through the executor (DESIGN.pdf), so only
the proxy's audit entry records those calls; denied calls are missing; and the session log is mutable,
executor-controlled and short-lived, so it is not evidence.

### 1.4 Requirements the options are judged against

1. Sustain ~5,000 writes/s on audit at 10x without losing an entry.
2. Append-only and tamper-evident. No update or delete path for application roles.
3. Query by tenant + agent + time range in seconds over the hot window.
4. Per-tenant isolation and per-tenant retention, with legal hold and GDPR erasure by id.
5. Portable. The repo has already rejected AWS Step Functions for single-cloud risk, and on-prem is deferred, not dropped.
6. Cheap long-term retention (up to 7 years for regulated tenants).
7. Credentials never stored (ids and credential names only).

### 1.5 Retention (defaults, per-tenant configurable)

Audit log defaults: hot 90 days (searchable, Postgres consumer), warm 1 year, cold 7 years in WORM storage (S3 consumer, future, AUDIT-3). Session log: 30 days after the session ends (decided in DB-3). Both are per-tenant settings from day one.
Legal hold overrides deletion (AUDIT-2). Typical drivers: SOC 2 12 months, PCI DSS 12 months (3 hot),
HIPAA 6 years, SOX/financial 7 years, FedRAMP about 1 year. Confirm with compliance before locking.

---

## 2. Calls

| # | Call | Status |
|---|---|---|
| DB-1 | Audit entries are streamed (Kafka or SQS) and separate consumer services persist them | **Decided** (direction); broker open, lean Kafka |
| DB-2 | Audit store: two independent consumers of the same stream. **Postgres consumer built first**; S3 Parquet archive consumer is future work (tracked as AUDIT-3) | **Decided** (sequencing); ClickHouse is a later third consumer |
| DB-3 | Session log: independent store, source of truth for conversation content; Temporal holds progress only | **Decided**; see "Decisions" under DB-3 |
| DB-4 | Retention is per tenant, tiered, with legal hold | Proposed |
| DB-5 | DynamoDB as primary store | Not chosen as primary; see section 4 |

### DB-1. Stream audit entries to a separate writer service

Producers (executor, proxy, sandbox-controller) publish an audit event to a broker. A **separate
audit-writer service** consumes it and writes to the audit store.

Why this is good: producers never depend on audit-store health or latency, the broker absorbs bursts
(the design already queues bursts as Temporal tasks), and several consumers can read the same stream
(hot store, cold archive, SIEM).

Consequences to design for (these are the risks of streaming an audit log):

1. **Audit before effect.** DESIGN.pdf writes [log 1] before dispatch. With streaming, the producer must
   wait for the **broker's** ack (Kafka `acks=all`), never for the audit writer, before the call proceeds.
   Calling `produce()` alone only buffers in memory, so a crash or broker outage could lose the entry
   after the effect happened. Fail closed if the broker cannot confirm. The entry written *after* the
   effect (the result) cannot be undone, so retry publishing until it succeeds rather than failing the call.
   Failure handling:

   | Failure | Behaviour | Fail the run? |
   |---|---|---|
   | Audit writer bug or down | Messages stay in the broker; fix and replay; alert on consumer lag | No |
   | Broker unreachable | Call has not run yet; Temporal activity retry with backoff | Not at once; only if the outage outlasts a set limit |
   | Writer lag beyond broker retention | Messages could expire unread | Alert early; keep retention far above repair time |
2. **At-least-once delivery.** Duplicates are normal (Temporal retries, consumer restarts). Give every
   entry a deterministic id, for example `hash(idempotency_key, attempt, log_point)`, and dedupe at the writer.
3. **Ordering.** Key the stream by `tenant_id` + `session_id` so one session's entries stay in order.
4. **Tamper evidence.** Do the hash chain in the writer, per tenant, not in producers. The writer is then
   the only component that can extend the chain.
5. **Credentials and scrubbing.** Scrub before publishing. The broker is a store too, so it needs
   encryption at rest and per-tenant access control.
6. **Poison events and lag.** A dead-letter topic or queue, plus an alert on consumer lag, so a stuck
   writer is visible rather than silent.

Broker options:

| | Kafka (MSK, Redpanda, Strimzi) | SQS (standard or FIFO) |
|---|---|---|
| Throughput | Far above 5k/s | Standard: fine. FIFO: about 300/s per message group, 3,000 with batching |
| Ordering | Per partition key | None on standard; FIFO per group |
| Replay | Yes, retention you set | No. Messages are gone once deleted; 14-day maximum retention |
| Fan-out to several consumers | Native (consumer groups) | Needs SNS in front of one queue per consumer |
| Portability | Runs anywhere, Kubernetes-native (Strimzi) | AWS only |
| Operations | Heavier unless managed | Almost none |
| Delivery | At-least-once, exactly-once with effort | At-least-once (standard) |

**Lean: Kafka-compatible.** Replay after a writer bug, fan-out, and portability matter more for an audit
stream than SQS's lower operating burden. SQS is acceptable for the POC or if the team is AWS-only and
accepts that there is no replay and one consumer. The broker is itself a new stateful system on the
critical path, which cuts against the design's "reuse existing machinery" instinct; weigh that.

### DB-2. Audit store: two consumers of one stream

Decision: run **independent consumers** on the same topic. Producers do not change when one is added.

| Consumer | Role | Status |
|---|---|---|
| **Postgres consumer** | Last ~90 days, fast queries by tenant, agent, user and time | **Build first** |
| **S3 Parquet archive consumer** | Immutable record (Object Lock), long retention up to 7 years | **Future work (AUDIT-3)** |
| ClickHouse consumer | Heavy or frequent analytics | Later, only if needed |

**Postgres consumer.** Insert and offset commit in one transaction, `ON CONFLICT DO NOTHING` on the
deterministic entry id for dedupe. Partition by day, index on `(tenant_id, agent_id, ts)`. Immutability
rests on role grants (INSERT/SELECT only) and the per-tenant hash chain, not WORM, so it is not the
long-term compliance record. Estimated volume: the upper bound is ~43M rows/day; at an assumed 20% of
peak that is ~8M/day, ~700M rows over 90 days, which partitioned Postgres can hold (est., measure first).

**S3 Parquet archive consumer (future).** S3 objects are immutable and Parquet cannot be appended to, so
the consumer buffers a window (for example 1 min or 128 MB), writes one new file per batch under
`audit/tenant=X/date=YYYY-MM-DD/<topic>-<partition>-<offset-range>.parquet`, and commits the Kafka
offset only after the upload. Deterministic file names plus S3 conditional writes (`If-None-Match`)
make retries idempotent. Costs: entries are visible only after a flush (minutes), small files need later
compaction, and per-tenant partitioning creates many small files for quiet tenants. The Kafka Connect S3
sink does the batching, partitioning and offset commits without custom code and can write Parquet.
Iceberg on top adds compaction and table semantics but more to run; defer. Store on S3 with Object Lock
(or GCS bucket lock / MinIO if portability is needed). Once this consumer exists, Kafka retention can
be days instead of long.

Snowflake is not recommended: audit data would leave the perimeter (FR12/NFR4), adds a vendor, and is the
most costly option for a store queried occasionally.

Engine options considered:

| Option | Fit | Concerns |
|---|---|---|
| **ClickHouse** (hot) + **S3 Object Lock, Parquet** (cold) | Handles 5k+/s, compresses well, fast time-range and tenant queries, cheap cold tier | Not transactional; run and operate a cluster. Object Lock needs S3 or a compatible store. Deferred until analytics need it |
| **PostgreSQL** (partitioned by day) | Familiar, transactional, easy role-based append-only, good at 1x | About 40M rows/day (upper bound) makes retention costly; fine with a short hot window and drop-partition. **First consumer** |
| **OpenSearch/Elasticsearch** | Strong search | Costly at this volume, weaker durability story, better as a search index than the system of record |
| **DynamoDB** | Scales writes with no operations | See section 4 |
| **Cassandra/ScyllaDB** | Write-heavy, portable | Ad-hoc audit queries need tables designed per query; no analytics |
| **Managed log/SIEM (Splunk, Datadog)** | Search and alerting built in | Very expensive at this volume; data leaves the perimeter (FR12/NFR4) |

Sequencing: Postgres consumer first, S3 Parquet archive consumer next (AUDIT-3), ClickHouse only if
analytics demand it.

### DB-3. Session log: an independent store

**Decision (direction).** The session log is the source of truth for conversation content. Temporal holds
only progress: `session_id`, current `seq`, step state, timers, human waits, retries. Each activity reads
its context from the log by `session_id` up to `seq`, so Temporal history stays small whatever the step
size. The audit store stays separate.

Why not Temporal history as the log: steps can be large; history is capped (about 50K events / 50 MB,
payloads about 2 MB; verify for the version in use); passing the whole conversation to each activity grows
history quadratically; Continue-As-New carries state as a size-limited input; large payloads would load
Temporal's database (the hardest store to scale, ~17k events/s at 10x); and keeping the only copy of the
conversation there makes leaving Temporal costly (D2 lists "history grows too large" as a reason to leave).

**Decisions (confirmed).**
- **TLS is on** for all connections to the session log database and object store, including in the MVP.
- **Large-payload threshold is configuration**, not code. Default 64 KB; bodies over it go to the object store with a pointer in the row.
- **Retention is 30 days after a session ends** by default, configurable per tenant. Legal hold overrides.

**Store.** Postgres for entry rows keyed by `(session_id, seq)`, plus the object store
for large bodies (threshold in `agent_executor/session_log/session_log.toml`, default 64 KB) with a pointer in the row.
Not partitioned by time (decided while building it): retention is per session and per tenant, which does not line
up with time partitions, so the purge job deletes by session instead. Options considered:

| Option | Fit | Concerns |
|---|---|---|
| **Postgres + object store** | Simple, transactional, already in the stack for Temporal and agent-crud | Keep rows small; blobs in the object store. **Lean** |
| DynamoDB | Natural key-value fit, TTL, no operations | 400 KB item limit; AWS-only (section 4) |
| Cassandra/ScyllaDB | Same access pattern, portable | Operational weight |
| Temporal history only | No extra store | Rejected: limits and coupling above |

**What is written, and when.** An entry is written at each state change, about three per step:

1. **Model reply**, when the model returns and before any tool is dispatched. A retry reads it from the log and does not pay for the model call twice.
2. **Tool call request** (arguments and idempotency key), before the tool runs. A request with no result after a crash means the effect may have happened, so a non-idempotent tool is reported as "outcome unknown" instead of being run twice. The request and result cannot be merged into one write.
3. **Tool result**, after the tool returns; large outputs go to the object store with a pointer.

Writes are idempotent by `(session_id, seq)`: a retry that finds the entry reuses it.

**Consistency with Temporal.** The two can disagree after a crash. Rule: the log is append-only and keyed
by `seq`, and every retry checks whether the entry exists before doing the work.

**Security.** The session log holds the most sensitive content in the platform (prompts, files, tool
outputs), so it needs more than the audit log does.

| Concern | Control |
|---|---|
| Who can access | Only the agent-executor's service identity (own database role). No human access by default; a break-glass path whose every use is itself an audit event |
| Tenant isolation | `tenant_id` on every row, enforced by Postgres row-level security with the tenant set per transaction, not only by a `WHERE` in code. The executor is shared multi-tenant code (LOOP-1), so the database is the second line of defence. Object store: per-tenant prefix and per-tenant access policy |
| Encryption at rest | Database and object store encrypted. MVP: shared keys. Target: per-tenant keys (envelope encryption with a KMS), which also allow crypto-shredding on erasure or offboarding |
| Encryption in transit | TLS to the session log database and object store, including in the MVP (decided), even though DESIGN.pdf leaves other service-to-service hops unencrypted for the MVP, because of what this store carries |
| Credentials | Never stored: the model and sandbox hold placeholders only, and the proxy scrubs API responses. Sandbox command output can still print a secret (AUDIT-1, open), so add secret-pattern scrubbing before write as defence in depth |
| Integrity | Application role has INSERT and SELECT only; deletion only by the retention job. The log is not tamper-evident (the audit log is). Unique `(session_id, seq)` rejects duplicates; also check the writer's attempt number so a frozen, stale worker that wakes cannot append (same fencing as tool calls) |
| Retention and erasure | 30 days after a session ends by default (decided), configurable per tenant; delete by session or tenant; backups follow the same retention; per-tenant keys give crypto-shredding. Legal hold overrides |
| Trace and metrics | Ids only; never copy log content into traces or logs (DESIGN.pdf) |
| Cross-tenant bugs | Residual risk: a bug in shared loop code could request another tenant's session. The tenant is taken from the workflow's session, not from the request, and RLS refuses a mismatch |

---

## 3. Other stores (not designed here)

| Store | Notes |
|---|---|
| Temporal persistence | Separate Postgres or Cassandra cluster; ~1.7k events/s (17k at 10x). Do not share with logs |
| agent-crud DB | Low volume, tenant-scoped, Postgres |
| Usage records | Daily rollup per tenant/agent; Postgres or the audit store |
| Object store | Workspace files, large session payloads, cold audit archive |
| Trace store | Ids only, never content (Langfuse; see observability doc) |

---

## 4. Why not DynamoDB?

I would not rule it out for the session log. I would not make it the **primary audit store**. The reasons,
roughly in order of weight:

1. **Portability.** DynamoDB exists only on AWS. The repo has already ruled out Step Functions for
   single-cloud dependency and deferred on-prem rather than dropped it. Choosing DynamoDB would reopen that
   decision for a core store. If the team has decided "AWS only", most of this objection goes away.
2. **The audit query does not fit.** "Every command agent X ran last Tuesday", per-user, per-session and
   tenant-wide exports mean a different key design per question. In DynamoDB that is a GSI each, each with
   its own write cost, and still no analytics or ad-hoc filtering. You end up exporting to S3 and querying
   with Athena, which is the cold tier anyway.
3. **Cost at audit volume (est.).** About 43M writes/day at 1x, 430M at 10x. On-demand writes are roughly
   $0.6-1.25 per million (verify current pricing), so tens of dollars a day at 1x and an order of magnitude
   more at 10x, before GSI writes multiply it. Storage of the hot window is also dearer than columnar
   storage.
4. **Append-only and tamper evidence.** IAM can deny update and delete, but there is no built-in
   immutability or WORM. You would still archive to S3 Object Lock.
5. **Item size.** 400 KB per item, which is fine for audit rows but can bite on session log payloads;
   large ones go to S3 anyway.
6. **Isolation and erasure.** Per-tenant isolation is by key prefix or table-per-tenant, which each have
   limits (table counts, hot partitions for one very busy tenant).

Where it does fit: the **session log** (key-value by session id, TTL for retention, no operations) if AWS
is accepted. It is also acceptable as the audit-writer's *buffer or index*, but not as the system of record.

---

## 4a. Implementation status

PR 1 (session log): store, Alembic migration, row-level security, two database roles, encryption with `key_id`,
scrubbing, large-body threshold and retention in config, the purge job, Docker Postgres, and the executor writing
three entries per tool step with idempotent, fenced writes. Not yet done, tracked as SLOG-2 in
poc-vs-production.md: a real object store and per-tenant keys.

Follow-up (context from the log, SLOG-1): the model activity now reads its context from the log, and the workflow no longer
holds or carries the conversation. The log gained two kinds (migration 0002): `input` (the messages that reach the agent
before a step's model call, the first one included) and `human_reply` (it shares the tool result's place: a step asks a
human or calls a tool, never both). Denied calls, calls that were not made and a sandbox recreated note are in the log too.
What a tool did is scrubbed before it is stored, so the model is now shown the scrubbed result; the user's own words, a
human's answer and the model's replies are replayed as they are. A result that cannot be written after the tool ran fails
the activity (retried; the tool service hands the stored result back) instead of being dropped, because the next context
is read from it. A context larger than the model's window is
handled when the view is built, not in the log: the log keeps everything, in full. It has one more kind for that (migration
0003): `summary`, a model-written summary of the steps up to a step, stored once at the negative position `-(step+1)` so
that it collides with no step's entries. It is scrubbed like a tool result (it is derived from them). See
[large-context-proposal.md](large-context-proposal.md).

PR 2 (audit publisher): the `AuditPublisher` interface (returns only when the event is durable, raises
`AuditUnavailable` otherwise), the event format, a fake that appends JSON lines to a file, and the executor's
[log 1] entry before every tool call, allowed or denied. It is a separate activity with a bounded retry (five
tries), so past the limit the model is told "audit unavailable" and the call is not made (fail closed); it does not
reuse the tool activity's retries, which would have reported "outcome unknown" for a call that never ran. The entry
after the effect ([log 2], [log 3]) belongs to the proxy and the sandbox, which are faked, so it is not emitted yet
(AUDIT-4). The event id is `<session>:<step>:executor.authorize`, the same on every retry, for the writer's dedupe.

PR 3 (audit writer): a separate service, `audit_writer/`, with its own database and migrations. It reads events through a
source interface (the file fake for now), and in one transaction per batch stores the events, extends each tenant's hash
chain, moves the stored source position and keeps unreadable records as dead letters. Duplicates are recognised by event id
(the event time comes from the workflow clock, so a retried event is identical and `(ts, event_id)` is a real key). The table
is partitioned by day with a default partition (a fresh install starts with a month of partitions, and `ensure_partitions` can move a day's rows out of the default one), so a missed partition job never loses an event; an event Postgres could never store (a NUL or lone surrogate in a model-supplied string) is set aside as a dead letter, and a source in a state that needs a person (file replaced or truncated, Kafka events expired) stops the writer with a non-zero exit rather than leaving it up and idle; the writer role cannot update or
delete, and a reader role sees only its own tenant (row-level security). `verify_chain` recomputes a tenant's chain.
Measured on this container with a local Postgres (one writer, batches of 500, 100-byte arguments): about 6,000 events/s (it was about
8,000 before the writer learned to set aside events Postgres would refuse), still above the 5,000/s estimated for 10x; a real network and replicated database will be slower, so measure there. Not done: encrypting
the arguments per tenant, dropping old partitions for retention, and the S3 archive consumer (AUDIT-3, AUDIT-5).

PR 4 (Kafka): `KafkaAuditPublisher` (confluent-kafka) returns only when the broker has acknowledged the event (idempotent producer,
`acks=all`, a per-message timeout), keys by `tenant/session`, and maps a failure to `AuditUnavailable` (retried, then the call is refused)
or, for an event the broker will never take (too large), `AuditRejected` (not retried). `KafkaSource` reads every partition itself and
seeks to the offsets the writer stored in Postgres with the events (no consumer group, so one writer); it re-seeks after a failed write,
refuses to skip events that expired before they were stored, and reports its lag. `docker-compose.yml` has a single-node KRaft Kafka and a
one-shot topic creator. What was verified without a broker is listed in the PR; the tests that need one are skipped unless
`TEST_KAFKA_BOOTSTRAP` is set.

Session ids are unique for the life of the system (the manager makes them, and the Temporal client now rejects a second start under an
id that was used, even after the first session ended): the session log and the audit trail key their records by session id, and a reused id
would meet the first session's closed records.

## 5. Encryption keys (design)

MVP uses shared keys (DESIGN.pdf); the target is per-tenant keys. Build the schema for the target now so
the switch is not a data migration.

- **Envelope encryption.** One key-encryption key (KEK) per tenant in a KMS; data-encryption keys (DEK)
  generated per tenant (for example per day or per session) and stored wrapped by the KEK. Cache DEKs in
  memory to avoid a KMS call per entry.
- **Postgres:** no per-tenant transparent encryption, so encrypt the payload columns in the application with
  the tenant DEK. Keep ids and timestamps in clear for indexing. Every row has `key_id`.
- **Object store:** server-side encryption with a per-tenant KMS key, set per object by tenant prefix.
- **Audit stream:** encrypt only the sensitive fields (command arguments); keep agent, tool, time and
  outcome searchable.
- **Access:** the executor is shared code, so bind each KMS grant to an encryption context of `tenant_id`.
  KMS then refuses to decrypt tenant B's data for a request carrying tenant A's context, even if the loop has a bug.
- **Rotation:** re-wrap the DEKs under the new KEK; do not re-encrypt the data.
- **Erasure:** disabling or deleting a tenant's key makes its session log and backups unreadable
  (crypto-shredding). Audit data under legal hold is not shredded.
- **MVP:** one shared KEK, but `key_id` and the encrypted payload column exist from day one.

## 6. Decisions on audit availability and testing

- **Audit is mandatory (decided).** If the broker cannot confirm the entry, the tool call does not run
  (fail closed). The producer retries with backoff up to a configurable limit; past it, the call fails with an
  "audit unavailable" error and no effect happens. No local buffering and then proceeding.
- **Load targets for tests:** the design's 10k calls/min (~167/s) as the target and 10x (~1,670/s) as the
  stress case. Correctness tests do not need a "real" rate. Real rates and entry sizes are measured in the
  POC to size production, not to write the tests.

## 7. Open questions

1. Is the deployment AWS only, or must it stay portable? **Not blocking.** The current choices (Kafka, Postgres, an S3-compatible object store) run anywhere. Only SQS and DynamoDB are AWS-only, and both are currently not chosen. Revisit if either comes back.
2. Retention: settled (section 1.5, DB-3). Only the compliance framework that might override the audit defaults is open. **Not blocking**; adjust the defaults if one applies.
3. Session log vs Temporal history: settled (DB-3).
4. Real call rate and average entry sizes: measure in the POC to size production. **Not blocking.**
5. Audit query speed: settled. A Postgres index on `(tenant_id, agent_id, ts)` is enough for now. The S3 and ClickHouse consumers are the later options if it stops being enough.
