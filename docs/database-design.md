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

### 1.4 Requirements the options are judged against

1. Sustain ~5,000 writes/s on audit at 10x without losing an entry.
2. Append-only and tamper-evident. No update or delete path for application roles.
3. Query by tenant + agent + time range in seconds over the hot window.
4. Per-tenant isolation and per-tenant retention, with legal hold and GDPR erasure by id.
5. Portable. The repo has already rejected AWS Step Functions for single-cloud risk, and on-prem is deferred, not dropped.
6. Cheap long-term retention (up to 7 years for regulated tenants).
7. Credentials never stored (ids and credential names only).

### 1.5 Retention tiers (proposal, pending compliance input)

Hot 90 days (searchable), warm 1 year, cold 7 years in WORM storage. Per-tenant tier setting from day one.
Legal hold overrides deletion (AUDIT-2). Typical drivers: SOC 2 12 months, PCI DSS 12 months (3 hot),
HIPAA 6 years, SOX/financial 7 years, FedRAMP about 1 year. Confirm with compliance before locking.

---

## 2. Calls

| # | Call | Status |
|---|---|---|
| DB-1 | Audit entries are streamed (Kafka or SQS) and a separate writer service persists them | **Decided** (direction); broker open |
| DB-2 | Audit store engine | Open, lean: ClickHouse hot + S3 Object Lock cold |
| DB-3 | Session log store | Open, lean: Postgres (partitioned) + object store for large payloads |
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
   wait for a broker ack (Kafka `acks=all`) before the call proceeds, and **fail closed** if it cannot
   publish. "Fire and forget" would let a command run with no record.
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

### DB-2. Audit store engine (options)

| Option | Fit | Concerns |
|---|---|---|
| **ClickHouse** (hot) + **S3 Object Lock, Parquet** (cold) | Handles 5k+/s, compresses well, fast time-range and tenant queries, cheap cold tier | Not transactional; run and operate a cluster. Object Lock needs S3 or a compatible store |
| **PostgreSQL** (partitioned by day) | Familiar, transactional, easy role-based append-only, good at 1x | About 40M rows/day makes retention costly; fine only with short hot windows and drop-partition |
| **OpenSearch/Elasticsearch** | Strong search | Costly at this volume, weaker durability story, better as a search index than the system of record |
| **DynamoDB** | Scales writes with no operations | See section 4 |
| **Cassandra/ScyllaDB** | Write-heavy, portable | Ad-hoc audit queries need tables designed per query; no analytics |
| **Managed log/SIEM (Splunk, Datadog)** | Search and alerting built in | Very expensive at this volume; data leaves the perimeter (FR12/NFR4) |

Lean: **ClickHouse hot + S3 Object Lock cold**, fed by the DB-1 writer. Use Postgres for the POC and 1x
if retention is short.

### DB-3. Session log store (options)

Access is always by `(session_id, seq)`, executor-only. Large payloads dominate size.

| Option | Fit | Concerns |
|---|---|---|
| **Postgres** (partitioned, payload offloaded to object store) | Simple, transactional, already likely in the stack for Temporal and agent-crud | Keep rows small; blobs in S3 |
| **DynamoDB** | Natural key-value fit, no operations, TTL | 400 KB item limit; AWS-only (section 4) |
| **Cassandra/ScyllaDB** | Same access pattern, portable | Operational weight |
| **Temporal history only** | No extra store | History has size/event limits; DESIGN.pdf lists this as an open risk |

Lean: **Postgres + object store**. First settle whether Temporal history can replace the session log for
resume (DESIGN.pdf open item). The audit store stays separate either way.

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

## 5. Open questions

1. Is the deployment AWS only, or must it stay portable? (Decides DynamoDB and SQS vs Kafka.)
2. Which compliance framework applies first, and what is the retention per tenant tier?
3. Does Temporal history replace the session log for resume?
4. Real call rate and average entry sizes. Measure them in the POC before sizing, since section 1.2 is
   an upper bound.
5. Who reads the audit store, and how fast must "last Tuesday" return (seconds for 90 days, minutes for older)?
6. Per-tenant encryption keys are the target and shared keys the MVP (DESIGN.pdf). Does the audit store
   need per-tenant keys on day one?
7. Fail-closed on broker outage: is the product willing to stop tool calls when the audit stream is down?
