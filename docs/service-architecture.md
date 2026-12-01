# High-Level Service Architecture

The data model (entities, fields, relationships, owning service) is in the [ERD](https://claude.ai/artifact/3hDY2yjae6a6yJB4SvdtjF#da588cf8-4f84.mgg5jg4tjhj.6966) in the Agent Platform Engineering Design doc, which also has the data security table. This document covers the services, the decisions behind them, and how a run flows through them.

## The services

- **ingress** — the one entry point. Checks the caller via auth/user-management, then routes: agent management → agent-crud-service, runs → agent-session-manager.
- **auth / user-management** — verifies the caller and resolves their User/Tenant.
- **agent-crud-service** — create/update/version Agents, including Agent-Env and the grants that say what they may call. Both agent-executor (is this tool allowed?) and agent-network-proxy (is this destination allowed?) read grants from here; neither holds its own copy of policy.
- **secret-manager** — stores and hands out Secrets. Its only caller is agent-network-proxy.
- **agent-session-manager** — owns the lifecycle of a Session and nothing else. On a start request it checks the tenant's admission quota, pins the Session to the Agent's current version for its whole run (even if the Agent is edited meanwhile), sets the deadline and a step cap (a hard ceiling on tool calls per session, the backstop against a runaway loop), and starts the run. It is the client's front door: start, submit a human response or rejection, cancel, check status. A Session moves created → admitted → waiting → resumed → cancelled/expired/done: a waiting session past its deadline is expired, and an explicit reject ends it. It is the Temporal **workflow client** (see Orchestration below).
- **agent-executor** — runs the session's reasoning loop (decide, call the model, pick a tool) as our own stateless platform code, not inside a sandbox. It checks every tool call against the Agent's grants and the step cap, writes the session log and the non-sensitive half of the audit trail, and holds no cluster permissions and no secrets. For a code/CLI tool it asks sandbox-controller for a sandbox and talks to it directly; for an API tool it asks agent-network-proxy to make the call; for an agent-as-tool call it asks agent-session-manager to start a child session. It is the Temporal **worker**. Because the loop is stateless and rebuilds from the session log, a crashed loop or lost sandbox is a retry, not a lost run.
- **sandbox-controller** — the only component with cluster permissions, and it does nothing else. It creates a sandbox in the tenant's namespace with resource limits, the session's deadline as a hard kill, and a network rule that lets only agent-executor reach it and lets it reach only agent-network-proxy; stops it on request; and registers its network address with the proxy. It never runs code and never sees a secret.
- **agent-network-proxy** — the only thing a sandbox can reach, and the only component that touches a real credential. It identifies the caller two ways: an executor call carries the session id and current attempt number (the epoch, in Option B), checked against agent-session-manager so a replaced executor is rejected; a sandbox call is identified by the network address sandbox-controller registered. Nothing is taken from what a request claims. Two mechanisms put a credential on a call:
  - **Reconfigurable endpoint** (declared API tool, MCP server, a CLI like `gh` *if* it accepts a custom host): pointed at the proxy at sandbox start with a placeholder token, and sends its request to the proxy in the clear over the internal network. Whether `gh` accepts this is not confirmed.
  - **Hardcoded endpoint**: sandbox-controller installs a proxy-controlled CA in the sandbox and routes HTTPS to the proxy, which terminates the connection with a per-host certificate, swaps the placeholder for the real credential, and opens its own connection to the destination. Tools that pin certificates or use client certificates fail closed and get no credential.

  Either way the proxy checks the destination against the session's grants and the tenant's rate limit, fetches the credential, forwards the request (idempotency key if side-effecting), scrubs the response, and writes the audit entry (credential *name* only). Traffic neither mechanism covers still reaches only the proxy, which can allow or deny by visible destination but cannot inject anything, so it usually fails, by design. It is stateless and horizontally scaled (~170 calls/sec at the brief's peak). See **PROXY-1** in [poc-vs-production.md](poc-vs-production.md) and [how-does-network-calls-work.md](how-does-network-calls-work.md).
- **llm-gateway** — every model call goes through here. Rate limits and cost tracking live here.
- **object store** — workspace files. Restored into a fresh sandbox on start, flushed on stop/exit.
- **session log** — agent-executor's append-only working record of the loop (every model response, tool call and result), read back to resume. Written and read only by agent-executor.
- **audit store** — the separate, append-only compliance record: every model call and tool call, who triggered it, credential names only. Written by agent-executor (non-sensitive "a call happened") and agent-network-proxy (anything that touched a credential, scrubbed). The answer to "show every command agent X ran", kept apart from the session log and session-manager's data so each can scale, retain and be secured differently.
- **trace store** — every component's traces, logs and metrics, tagged with tenant, agent, session and triggering user. Session id is the trace id, step number is the span.
- **rollup job** — sums usage records per tenant, agent and day, and tells agent-session-manager to refuse new runs at admission when a tenant crosses its budget.

## Hard problem: the agent must never get a token or secret

Most of the privilege-splitting in this design exists to hold this one line; the mechanism is the agent-network-proxy entry above. It is called out because it's genuinely hard, not settled: worth a hard look in review for whether this split earns its complexity, or whether a simpler design gives the same guarantee.

## Key decisions

### Where the agent loop runs

- **Loop in the platform (chosen).** The loop is our own trusted code in agent-executor. A sandbox is created lazily, on a session's first code tool call, kept for that session so workspace files survive, and released when idle.
- **Loop in the sandbox (not chosen, the earlier design).** The loop ran inside a sandbox for the whole session, talking to a mediating gateway over a session token minted for it.

Why the platform loop:
- **The grant check is a real control.** Code runs only because the trusted loop asked; in the sandbox design the loop and shell shared a process, so the check was advisory.
- **Lower idle cost.** A session that only calls models and APIs never pays for a sandbox.
- **Simpler resume.** A lost sandbox is a tool-call error to retry.
- **Fewer security parts.** No session token to mint, no sandbox that can claim an identity. Cluster permissions shrink to sandbox-controller.
- **Smaller escape blast radius.** An escaped sandbox exposes one code call, not the whole run.

The cost: the loop is shared multi-tenant code, so a bug in it can cross tenants. It still can't leak a secret. Mitigation (per-tenant worker pools or namespaces) is undecided, tracked as **LOOP-1** in [poc-vs-production.md](poc-vs-production.md).

**Upgrade path** for a tenant who brings their own loop code: that loop is no longer trusted, so for that tenant it moves into a sandbox and gets the advisory-only grant check of the sandbox design.

### Orchestration

Something has to keep a session alive across crashes, retries and days-long human waits.

- **Option A — Temporal (chosen for the first implementation).** Each Session is one workflow. agent-session-manager starts it, sends a human's response or rejection as a signal, cancels it, and reads status from it; the deadline is a workflow timer. agent-executor is the worker: the loop runs as workflow and activity code, with each model or tool call a retried step, and heartbeats so a dead worker's work moves to another.
- **Option B — our own state table and reconciler (fallback).** A reconciler watches for a session whose desired state doesn't match reality (nothing progressed, nothing reported) and starts a fresh executor, without needing to know why. Each start bumps the Session's **epoch**, which the executor carries on every call, so a stale executor can't take effect. Executors heartbeat to agent-session-manager.

Why A: it's the faster build. Retries, human waits, deadlines, rate limits, pod-failure recovery, per-tenant separation and payload encryption come with it, instead of us building a reconciler, fencing and heartbeats. Nothing else changes; secrets never enter a workflow, only their names.

The cost: a third-party dependency (hosted and billed per use, or self-run) on the critical path of every session, and workflow code must follow Temporal's rules (deterministic, versioned when changed). Cost and vendor reliance are the reasons we'd leave.

Implementation choices for the Temporal version, and what was rejected, are in [design-choices.md](design-choices.md).

**Keeping it replaceable:** agent-session-manager reaches Temporal only through its own interface (start, respond, reject, cancel, status), and the Temporal-specific code sits in one adapter on each side. Moving to Option B means writing a second adapter, not changing clients or other services.

**Not chosen:** LangGraph as the engine. Its checkpointing and `interrupt()` cover human waits, but durability is secondary to its purpose of defining agent graphs, and its scaled story leans on a commercial platform. A custom-built engine is Option B. Changing engines later is a re-platform, which is why Temporal sits behind our own interface.

### Implementation language

Leaning Go for the control plane: it fits Temporal's Go SDK and keeps the footprint small. Not final: it flips to Python if orchestration or the agent layer moves to a Python-first framework. At ~170 calls/sec, throughput puts little pressure on the choice. Cheap to change now, hard once code exists. Reasoning is in [language-and-framework-choice.md](other/language-and-framework-choice.md).

## Overview

```mermaid
%%{init: {'themeVariables': {'fontSize': '20px'}, 'flowchart': {'nodeSpacing': 60, 'rankSpacing': 90}}}%%
flowchart TB
    CLIENT[Client] --> ING[ingress]
    ING --> AUTH[auth / user-management]
    ING --> CRUD[agent-crud-service]
    ING --> SM[agent-session-manager]
    CRUD --> CRUDDB[(database)]
    SM -->|admits against quota, starts workflow| TMP[Temporal]
    TMP -->|hands work to the worker| EX[agent-executor: runs the loop]
    EX -->|usage, for cost| SM
    EX -->|model call| LLM[llm-gateway]
    EX -->|is this tool allowed?| CRUD
    EX -->|general call record| AUDIT[(Audit store)]
    EX <-->|writes + reads, for resume| SLOG[(Session log)]
    EX -->|start/stop, lazy per session| SBXCTL[sandbox-controller]
    SBXCTL -->|creates, in tenant namespace, with deadline + network rule| SBX[Sandbox]
    EX <-->|run command / result| SBX
    EX <-->|workspace files, on sandbox create/release| OBJ[(Object store)]
    EX -->|API tool call| ANP[agent-network-proxy]
    EX -->|agent-as-tool call: start a child session| SM
    SBX -.outbound call, placeholder token.-> ANP
    ANP -->|is this destination allowed?| CRUD
    ANP --> SEC[secret-manager]
    ANP -->|credential injected| EXT[(External service)]
    ANP -->|audit entry, scrubbed| AUDIT
```

The split that matters most: agent-executor runs the loop but holds no cluster permissions and never touches a secret; sandbox-controller is the only thing with cluster permissions; agent-network-proxy is the only thing that touches a credential. The sandbox can reach only the proxy and holds only a placeholder token. "External service" is reached only through the proxy, whether the call came from a declared API tool or from code in the sandbox. The three flows below walk through this picture.

## Flow 1 — Managing an agent

```mermaid
%%{init: {'themeVariables': {'fontSize': '18px'}, 'sequence': {'actorMargin': 80, 'messageMargin': 50, 'boxMargin': 15, 'width': 160, 'height': 50}}}%%
sequenceDiagram
    participant C as Client
    participant ING as ingress
    participant A as auth/user-management
    participant CRUD as agent-crud-service
    participant DB as database

    C->>ING: create/update Agent (incl. Agent-Env)
    ING->>A: who is this?
    A-->>ING: User + Tenant
    ING->>CRUD: forward request
    CRUD->>DB: write Agent (version, Agent-Env, tools...)
    DB-->>CRUD: ok
    CRUD-->>ING: Agent record
    ING-->>C: Agent record
```

No session, no executor: this path never leaves the control plane.

## Flow 2 — Starting a run

```mermaid
%%{init: {'themeVariables': {'fontSize': '16px'}, 'sequence': {'actorMargin': 65, 'messageMargin': 40, 'boxMargin': 12, 'width': 140, 'height': 45}}}%%
sequenceDiagram
    participant C as Client
    participant ING as ingress
    participant SM as agent-session-manager
    participant TMP as Temporal
    participant EX as agent-executor (runs the loop)
    participant CRUD as agent-crud-service
    participant SLOG as Session log
    participant AUDIT as Audit store
    participant LLM as llm-gateway
    participant SBXCTL as sandbox-controller
    participant SBX as Sandbox
    participant OBJ as Object store
    participant ANP as agent-network-proxy
    participant SEC as secret-manager
    participant EXT as External service

    C->>ING: start run (Agent id, input)
    ING->>SM: forward (User/Tenant attached)
    SM->>SM: check tenant quota, admit Session, pin to Agent's current version, set deadline + step cap
    SM->>TMP: start the session's workflow
    TMP->>EX: hand the work to a worker
    EX->>CRUD: get Agent definition (incl. Agent-Env)
    EX->>SLOG: read, if this is a resume
    loop until done, needs a human, or hits the step cap
        EX->>LLM: model call
        LLM-->>EX: response (e.g. "call this tool")
        EX->>SLOG: write call + response
        EX->>EX: check against the session's step cap
        EX->>CRUD: is this tool allowed?
        alt runs as code
            EX->>SBXCTL: start a sandbox for this session, if it doesn't have one yet
            SBXCTL->>SBX: create, in the tenant's namespace, with resource limits + deadline + a network rule (sandbox reaches only agent-network-proxy)
            SBXCTL->>ANP: register this sandbox's network address, mapped to the session + tenant
            EX->>OBJ: restore prior workspace files, if any
            EX->>SBX: run the command
            opt the code calls a configured endpoint (e.g. gh, pointed at the proxy with a placeholder token)
                SBX->>ANP: outbound request, placeholder token, in the clear
                ANP->>ANP: identify tenant + session from the sandbox's registered network address
                ANP->>ANP: check tenant rate limit
                ANP->>CRUD: is this destination allowed?
                ANP->>SEC: get the credential
                ANP->>EXT: forward it, credential injected
                EXT-->>ANP: response
                ANP->>AUDIT: write audit entry (credential name only, response scrubbed)
                ANP-->>SBX: response, scrubbed
            end
            SBX-->>EX: result
        else hits a declared API tool
            EX->>ANP: make this call (session id + attempt number attached)
            ANP->>ANP: identify tenant + session from the session id, check the attempt is current
            ANP->>ANP: check tenant rate limit
            ANP->>CRUD: is this destination allowed?
            ANP->>SEC: get the credential
            ANP->>EXT: forward it, credential injected (idempotency key if side-effecting)
            EXT-->>ANP: response
            ANP->>AUDIT: write audit entry (credential name only, response scrubbed)
            ANP-->>EX: result
        else agent-as-tool
            EX->>SM: start a child session
            SM-->>EX: child session's result, once it completes
        end
        EX->>SLOG: write the result
        EX->>AUDIT: write call record (non-sensitive)
        EX->>SM: meter usage
    end
    EX->>OBJ: flush workspace files, if a sandbox is running
    EX->>SBXCTL: stop the sandbox, if one is running
    Note over EX: loop exits (done, or waiting on a human)
    EX->>SM: report: resource use
    Note over EX,SBX: the session's deadline ends any running sandbox regardless, if nothing else already has
```

An agent-as-tool call needs no credential, sandbox or proxy: the executor asks agent-session-manager directly to start a child session.

## Flow 3 — Resuming, rejecting, or expiring a wait

```mermaid
%%{init: {'themeVariables': {'fontSize': '18px'}, 'sequence': {'actorMargin': 75, 'messageMargin': 45, 'boxMargin': 15, 'width': 150, 'height': 50}}}%%
sequenceDiagram
    participant H as Human
    participant ING as ingress
    participant SM as agent-session-manager
    participant TMP as Temporal
    participant EX as agent-executor

    Note over TMP: Workflow is "waiting" (a signal or the deadline timer will wake it) - no executor running
    alt human responds before the deadline
        H->>ING: submit response
        ING->>SM: forward response
        SM->>TMP: signal the workflow with the response
        TMP->>EX: hand the work to a worker
        Note over EX: continues the loop (same pinned Agent version),<br/>rebuilding context from the session log, continuing from Flow 2.<br/>A sandbox is only (re)created, lazily, if a code tool call needs one.
    else human rejects
        H->>ING: submit rejection
        ING->>SM: forward rejection
        SM->>TMP: signal rejection, workflow ends as "cancelled"
    else deadline passes with no response
        TMP->>TMP: timer fires, workflow ends as "expired"
    end
```

## Observability and cost

Every component tags its traces, logs and metrics with tenant, agent, session and triggering user (OpenTelemetry). An operator asks four questions, each with one source:

| Question | Where the answer comes from | Owner |
|---|---|---|
| What is agent X doing now? | Session status, the latest session log entry, and agent-executor's heartbeat, queried by agent id | agent-session-manager |
| What happened in this run? | The trace for the session, with the audit record for each call | Every component emits; one trace store |
| What has agent X or tenant Y cost? | Usage records from llm-gateway (tokens, model cost), sandbox-controller (sandbox time), agent-network-proxy (outside calls), summed per tenant, agent and day | The rollup job |
| Is a tenant over budget? | A budget threshold on the rollup raises an alert and tells agent-session-manager to refuse new runs at admission | Rollup job and agent-session-manager |

Alert routing, metric retention, dashboard layouts and the rollup schedule are not designed.

## Open points

- **Stale-executor check at the proxy.** The proxy needs to know a call comes from the current attempt. Under Temporal that answer has to come from Temporal's attempt info via agent-session-manager; not yet confirmed cheap enough at ~170 calls/sec.
- **Session log vs Temporal history.** Temporal's history may cover what the session log does for resume; not decided. The audit store stays separate either way.
- **Moving off Temporal with sessions in flight** — drain them, or migrate; not decided.
- **Encryption keys and in-cluster encryption.** The MVP uses shared keys and unencrypted service-to-service hops inside the cluster. Per-tenant keys and encrypting those hops are later work.
- **Cross-tenant loop bugs.** Shared executor code can cross tenants; per-tenant worker pools or namespaces are undecided (LOOP-1).
- **Proxy as a chokepoint.** It must stay stateless and horizontally scaled to hold ~170 calls/sec, and 10x beyond.
- **Whether `gh` accepts a custom host.** Unconfirmed; if not, it uses the certificate mechanism.

Retention, data residency and legal hold for the audit store are deferred; see **AUDIT-2** in [poc-vs-production.md](poc-vs-production.md).
