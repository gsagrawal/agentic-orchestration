# POC vs. Production — Scope Exceptions Tracker

Status: living document. Every time the POC deliberately takes a shortcut
against a locked requirement (for speed, cost, or simplicity), it gets
recorded here with a priority for closing the gap before real tenant data
or production traffic depends on it. Nothing in here is accidental scope
creep — each row is a conscious, called-out trade-off, not a quiet
reversal of the requirement it defers.


## Priority levels

- **P0** — must be closed before any real/sensitive tenant data flows
  through the system. Blocks production go-live.
- **P1** — should be closed before general availability, not strictly
  blocking a limited/trusted pilot.
- **P2** — acceptable to defer indefinitely; revisit if it becomes a real
  problem.

## Tracker

| ID | Area | POC shortcut | Production requirement deferred | Priority | Status | Reference |
|----|------|---------------|----------------------------------|----------|--------|-----------|
| OBS-1 | Observability / cost monitoring | Use Langfuse Cloud (hosted SaaS) instead of self-hosting | FR12 / NFR4 — tenant prompts/outputs must not leave the perimeter to a third party | **P0** | Open | [observability-and-cost-monitoring.md](other/observability-and-cost-monitoring.md) |
| AUDIT-1 | Audit logging | Credential injection outside the agent's view mitigates most in-command secret exposure, but general redaction of secrets a command legitimately prints (env dump, file read, API response) is not solved | FR11 / FR12 — audit trail must never leak a secret, even one the command had legitimate access to | **P1** | Open | FR11 |
| AUDIT-2 | Audit logging | Audit store is append-only with no retention period, data-residency handling, or legal-hold support defined | FR11 / NFR9 — compliance-grade audit needs a defined retention policy, residency controls, and legal hold before carrying real compliance-sensitive tenant data | **P1** | Open | [DESIGN.pdf](../DESIGN.pdf) |
| AUDIT-3 | Audit logging | Only a Postgres consumer writes audit entries from the stream; there is no immutable archive | FR11 / NFR9 — compliance-grade audit needs a WORM record (S3 Parquet with Object Lock) and long retention beyond the Postgres hot window | **P1** | Open | [database-design.md](database-design.md) |
| AUDIT-4 | Audit logging | Audit is off unless `AUDIT_FAKE_FILE` is set (`AUDIT_REQUIRED=1` makes a worker refuse to start without it); an audited call can show "allowed" for a call whose later outcome is unknown, since the outcome entries are not emitted. Only the executor's own entry before a tool call ([log 1]) is emitted, and the stream is a file fake (one JSON line per event), not Kafka. The proxy and sandbox entries ([log 2], [log 3]) do not exist because those services are faked. The events carry the tool arguments, scrubbed by pattern, so a secret in a command can still slip through (AUDIT-1) | DB-1 — a broker with replication and per-tenant access control, and every component writing its own entry | **P1** | Open | [database-design.md](database-design.md) |
| TEMPORAL-1 | Data security | Temporal payloads are not encrypted: the workflow history holds the conversation, tool arguments and results in clear (also the audit arguments before they are scrubbed), and sessions started before a deploy carry an empty `user` for the audit trail | DESIGN.pdf (Data security) — payloads encrypted with a key we control before they reach Temporal (a payload codec), and the workflow carrying the starting user for sessions already running | **P0** | Open | [DESIGN.pdf](../DESIGN.pdf) |
| AUDIT-5 | Audit logging | The audit writer stores the (pattern-scrubbed) tool arguments in clear in Postgres; partitions are created by a scheduled command, not automatically; old partitions are not dropped; the chain is verified only when someone runs `audit_writer.verify`; the writer reads one file, not Kafka | DB-2 — sensitive fields encrypted with per-tenant keys, partition lifecycle for the 90-day hot tier and the move to the archive, a scheduled chain check with an alert, and a real broker | **P1** | Open | [database-design.md](database-design.md) |
| KAFKA-1 | Audit stream | The Kafka publisher and reader are verified here against fake clients, and the one real-client check that needs no broker (an unreachable broker fails fast); the tests against a real broker have not been run on the machine that wrote them (no Docker, and starting a broker there was not permitted). The dev broker is single-node, plaintext, one copy (so `acks=all` means one replica). One writer reads every partition (no consumer group); the audit topic is kept 7 days | DB-1 — a replicated cluster (3 brokers, `min.insync.replicas=2`), TLS and auth, partition ownership so writers can scale out, and the real-broker tests run in CI | **P1** | Open | [database-design.md](database-design.md) |
| SLOG-2 | Session log | The object store is a local-folder fake, encryption uses one shared key from the environment, and the DSN uses dev passwords | DB-3 — S3-compatible object store, per-tenant keys (KMS) with an encryption context, and real role credentials | **P1** | Open | [database-design.md](database-design.md) |
| SLOG-3 | Session log | Phases 1 and 2 are built (stubbing is opt-in per agent, by holding `read_result`): the model is shown what fits its budget (the oldest whole steps are dropped, with a marker). Not yet: the token count is an estimate (characters / 4) with a safety margin, not each provider's own count; the model name and its window are FAKED config; a dropped step's detail is not visible to the model (summaries, phase 3, are next) | A bounded context built from the log: recent messages kept as they are, older ones summarised, large tool outputs kept out of the context and fetched on request | **P1** | Open | [database-design.md](database-design.md) |
| SLOG-4 | Session log | Sessions running when the context moved from the workflow to the log cannot continue (their conversation is in the old workflow history). A worker with no `SESSION_LOG_DSN` keeps the log in a local SQLite file | Drain the executor before this change is deployed; set `SESSION_LOG_DSN` on every worker (the strict mode used for the audit trail, `AUDIT_REQUIRED`, is a model for it) | **P1** | Open | [database-design.md](database-design.md) |
| LOOP-1 | Tenant isolation | The reasoning loop runs as shared, multi-tenant platform code (agent-executor) rather than inside a per-tenant sandbox; a bug in it can affect more than one tenant's session, though it still can't expose a secret | Tenant isolation requirement — a loop bug shouldn't be able to affect another tenant's session at all | **P1** | Open | [DESIGN.pdf](../DESIGN.pdf) |
| PROXY-1 | Credential injection | Two mechanisms, neither fully built: (1) point a tool's endpoint at agent-network-proxy directly (works only if the tool accepts a custom host — confirmed for `gh`); (2) install a proxy-controlled CA in the sandbox and let the proxy transparently decrypt/re-sign HTTPS for a hardcoded endpoint (needs real CA infrastructure — generation, rotation, per-host signing — none of it built yet, and it fails closed for any tool that pins a certificate or does its own mTLS, by design). gRPC could use either mechanism in principle but that relay isn't built; raw TCP has no credential slot regardless | Any tool whose endpoint can't be reconfigured and isn't covered by a working TLS-intercept, any tool doing cert pinning/mTLS, or anything needing credentialed gRPC/raw TCP, has no supported path yet | **P1** | Open | [DESIGN.pdf](../DESIGN.pdf), [how-does-network-calls-work.md](how-does-network-calls-work.md) |
| STORE-1 | Storage | The tool service, sandbox and notifier fakes use SQLite files on one machine, and Temporal runs as a single-node in-memory dev server | In production use a real database (network delay, real transactions across an effect and its ledger, failover) and a real multi-node Temporal cluster (durable history, real network splits so zombies are common, many workers on one queue) | **P1** | Open | [agent-scheduler-temporal/README.md](../README.md) |
| DEPLOY-1 | Deployment | No Kubernetes: the session manager, executors and tool service run as separate OS processes on one machine, and the process boundary stands in for the pod boundary | A real Kubernetes cluster and service deployment: container images, several session-manager pods (the quota check needs more than a small lock then), pod restarts, real network between services, per-service resource limits | **P1** | Open | [agent-scheduler-temporal/README.md](../README.md) |

## How to use this

When a POC decision knowingly trades a locked requirement for speed, add a
row here (not just a mention buried in the topic document) so it stays
visible across the whole project rather than only in the document where it
was decided. The topic document keeps the full reasoning; this tracker is
the index of "things that must not be forgotten before production."
