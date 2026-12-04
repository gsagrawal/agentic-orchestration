# Time Tracking

High-level time log for this project — by topic/activity, not line-by-line.
Logged at the end of a working session, not continuously. Values marked
**TBD** need to be filled in; I don't have access to actual wall-clock
duration, only the sequence of what was discussed.

## Log

High-level, one row per working session — not per topic or per message.

| Date | Start | End | Duration | Topics covered |
|------|-------|-----|----------|-----------------|
| 2026-11-24 | 5:01 PM | 5:50 PM | 49 min | Requirements brainstorm (5 pillars) → FR/NFR + ERD captured in [requirements.md](requirements.md) → durable-execution engine evaluation ([durable-execution-engine.md](durable-execution-engine.md)) → topic scaffolding ([sandbox-design.md](sandbox-design.md), [durability-and-resilience.md](durability-and-resilience.md)) → observability & cost monitoring deep dive, incl. Langfuse vs. Phoenix and POC phasing ([observability-and-cost-monitoring.md](observability-and-cost-monitoring.md)) → POC-vs-production tracker seeded ([poc-vs-production.md](poc-vs-production.md)) → docs moved under `docs/`, this log set up |
| 2026-11-25 | — | — | 30 min | Language/framework discussion ([language-and-framework-choice.md](language-and-framework-choice.md)) → challenged own assumption on agent reasoning, opened [agent-model.md](agent-model.md) → full problem statement reconciled ([problem-statement.md](problem-statement.md)), scale corrected, new FR/NFR + `USER` entity → multi-agent future-readiness resolved (additive `parent_run_id`) → major calls register created ([major_calls.md](major_calls.md)) → core assumptions captured and stress-tested ([assumptions.md](assumptions.md)): platform-owned durability, two mandatory choke points, multi-agent as a tool call → agent runtime/integration surface opened and partly resolved ([agent-runtime.md](agent-runtime.md), MC-5) → several open questions closed (trust-level isolation, in-command secret redaction, POC scope for compliance/multi-region/SLA) → full document review → high-level service architecture synthesized ([service-architecture.md](service-architecture.md)), with a new lean on the state-store split pushed back into [state-store.md](state-store.md) |
| 2026-11-25 | — | — | 1 hr | Architecture discussion + devil's advocate on [service-architecture.md](service-architecture.md): rebuilt around entities/services (Agent, Agent Session, Secrets, Agent-Env, User) → iterated agent-session-manager vs. agent-executor responsibilities through three framings, settling on session-manager owning desired state as the client-facing front door → added gateway + auth/user-management + agent-crud-service's own database → added 3 flow diagrams + overview diagram, fixed tool-call representation, Agent-Env confusion, a broken Mermaid label, and diagram sizing → split agent-executor into agent-executor (cluster/infra privileges) + agent-gateway (secrets/LLM-gateway/audit privileges) after spotting a privilege-mixing loophole → full devil's-advocate pass against requirements.md/problem-statement.md → deep dive on one finding (per-call vs. per-session sandboxing for code execution): found FR2's "per call" was never actually argued for, decided to keep the single sandbox with a documented local-compute-only caveat and a hybrid upgrade path for untrusted agent code |
| 2026-11-26 | — | — | 0.5 hr | Architecture review/correction on [service-architecture.md](service-architecture.md): resolved audit trail as its own append-only store, separate from session-manager's status/usage → moved the reasoning loop out of the sandbox into agent-executor (Option A vs. B), with a sandbox created lazily only for code tool calls → corrected a 17-step walkthrough to keep agent-gateway rather than drop it, and split cluster permissions into a new sandbox-controller → replaced agent-gateway with a narrower agent-network-proxy plus a placeholder-token network rule, so arbitrary sandboxed code (not just declared API tools) never sees a real credential → split the session log (executor's own resume record) from the audit store (the compliance trail) → flagged "the agent must never get a token" as an explicit hard problem, not a solved one → review found rate limiting was dropped when agent-gateway was removed and never reassigned, the placeholder-token network mechanism is underspecified, and the service count is now large relative to the stated build budget |
| 2026-11-26 | — | — | 1 hr | Architecture on network calls, worked out against [how-does-network-calls-work.md](how-does-network-calls-work.md): fixed the rate-limiting regression with a per-session step cap (agent-executor) plus a per-tenant rate limit back in agent-network-proxy → added observability and cost (OpenTelemetry tracing, a four-question operator table, a new trace store and rollup job with budget-triggered admission refusal) and then dropped the now-stale database-lines TODO → walked through and corrected how credential injection actually works for HTTP, HTTPS, `gh`, and MCP calls: an initial "transparent at the network layer" claim was wrong, then over-corrected to drop TLS interception entirely, settling on two real mechanisms (point a reconfigurable tool's endpoint at the proxy directly, or a certificate-signing intercept for a hardcoded one) each with its own failure mode → resolved caller identity via a session id + epoch (fencing a zombie executor) or a sandbox's registered network address |
| 2026-11-26 | — | — | 15 min | Asked the agent to write the code for the scheduler and runtime |
| 2026-11-26 | — | — | 15 min | Asked the agent to write the sandbox executor and the session manager using state tables |
| 2026-11-30 | — | — | ~15 min | Triggered the agent to implement the sandbox engine and the scheduler, the latter in two variants (Temporal-based and state-table-based); kicked off in parallel, the agent did the work later |
| 2026-11-30 | — | — | 30 min | Updated and reviewed/edited the ERD, with changes made for Temporal as the first choice |
| 2026-11-30 | — | — | 15 min | First code review of agent-scheduler using Temporal |
| 2026-11-30 | — | — | 15 min | Checked the state-table implementation and did an initial review of its code |
| 2026-11-30 | — | — | 30 min | Further code review and fixes on the Temporal scheduler |
| 2026-11-30 | — | — | 30 min | Demo preparation |
| 2026-12-01 | — | — | 30 min | Submission prep: wrote the AI usage log ([docs/ai_usage.md](docs/ai_usage.md)) from the detailed log, reviewed the ERD again for missing pieces, cases for demo |
| 2026-12-01 | — | — | 15 min | Ran all the demos one after the other (`make demo`), fixed the one that blocked the next |
| 2026-12-01 | — | — | 30 min | More code reviews, demos and cleanup |
| 2026-12-01 | — | — | 15 min | Final review of the code and design, and minor edits |
| 2026-12-01 | — | — | 15 min | Design doc cleanup |
| 2026-12-01 | — | — | 30 min | Discussion on the database for the session log and the audit log (scale from the design, retention, Kafka and a separate writer, Postgres first with a Parquet archive later, session log kept independent of Temporal) → [database-design.md](database-design.md) → kicked off the agent work to build the session log and the audit pipeline (publisher, Postgres writer, Kafka) as four pull requests |

## How to use this

Add a row per working session, with start/end time and a short arrow-chain
of what was covered — high level only, not a stopwatch log of individual
steps.
