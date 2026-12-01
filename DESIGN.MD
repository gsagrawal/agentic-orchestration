# Agent Platform Engineering Design

Nov 30, 2026 · @Ghanshyam

Each agent session runs as a Temporal workflow whose loop is trusted platform code, and every sandbox can reach only one proxy that holds all credentials.

## Problem and requirements

Run hundreds of different agents at once on Kubernetes, where agents execute code and call tools, without one agent being able to harm another agent, the platform or its tenant's data. Auditors must be able to ask "show me every command agent X ran last Tuesday".

| Requirement | How the design meets it |
| --- | --- |
| Scale: \~1000 concurrent agents, \~10k tool calls/min (\~170/s), plan for 10x | Stateless executors and a stateless, horizontally scaled proxy. A sandbox is created only when a tool needs to run code. |
| Safe tool calls | The executor checks the agent's grants before every call. Credentials exist only in the proxy. Every call is attributed to agent, tenant and triggering user in the audit store. |
| Kubernetes-native | Sandboxes are created in per-tenant namespaces with resource limits, a deadline and a network rule. Only sandbox-controller holds cluster permissions. |
| Sandboxed execution | A sandbox can reach only the proxy, holds only a placeholder token, and is killed at the session deadline. |
| Durability | One Temporal workflow per session. The loop is stateless, so a pod restart, node drain or deploy is a retry. |
| Observability | Every component tags traces with tenant, agent, session and user. Usage rolls up per tenant, agent and day. |

## Goals and non-goals

The first version must keep every secret away from agents, isolate tenants completely, and record every call.

**Goals**

- An agent can never obtain a token or secret.
- Compute, network, files and credentials are isolated per tenant.
- Every model call and tool call is recorded and queryable.

**Non-goals for the first version: everything under Future work below.**

## Architecture

Privileges are split so no single component can do everything: the executor runs the loop but has no cluster permissions and no secrets, sandbox-controller alone has cluster permissions, and the proxy alone touches credentials.

&#91;embedded content: services and calls · executor and proxy highlighted\]

A run enters through ingress, is started by session-manager through Temporal, and is carried out by the executor. Code runs in a sandbox that can reach only the proxy.

| Service | Job |
| --- | --- |
| ingress | Single entry point. Authenticates the caller, sends agent management to agent-crud-service and runs to agent-session-manager. |
| agent-crud-service | Creates, updates and versions Agents, including Agent-Env and the grants that say what an agent may call. The executor and the proxy both read policy from here. |
| agent-session-manager | Session lifecycle only: status, deadline, usage totals. Checks tenant quota, sets the step cap, acts as Temporal workflow client. |
| agent-executor | Runs the loop as stateless platform code: model call, grant and step-cap check, tool dispatch. Temporal worker. |
| sandbox-controller | Creates and stops sandboxes in the tenant namespace. Registers each sandbox's network address with the proxy. |
| agent-network-proxy | The only thing a sandbox can reach. Identifies the caller, checks destination and rate limit, injects the credential, scrubs the response, writes the audit entry. |
| secret-manager | Stores and hands out secrets. Its only caller is the proxy. |
| llm-gateway | Every model call goes through it. Rate limits and cost tracking. |
| Stores | Session log (executor's working record), audit store (compliance record), object store (workspace files), trace store. |

## Key decisions

Five decisions shape everything else. The first three set the architecture: the platform runs the loop, Temporal keeps sessions alive first, and the proxy is the only place a credential exists. The last two record the engines not chosen and the language.

### D1. The platform runs the loop, not the sandbox

The loop is our own trusted code in agent-executor. A sandbox is created lazily on a session's first code tool call and released when idle.

- The grant check becomes a real control: code only runs because the trusted loop asked for it.
- A session that only calls models and APIs never pays for a sandbox.
- Resume is simpler: a lost sandbox is a tool-call error to retry.
- An escaped sandbox exposes one code call, not the whole run.

**Cost:** the loop is shared multi-tenant code, so a bug in it can cross tenants. It still cannot leak a secret. Per-tenant worker pools or namespaces are the mitigation, not yet decided.

### D2. Temporal for orchestration in the first implementation

Each session is one Temporal workflow. agent-session-manager is the workflow client and agent-executor is the worker. A human's response or rejection is a Temporal update with a validator (the caller learns at once whether it was accepted), the workflow checks the deadline at each step boundary, and each model or tool call is a retried step. Temporal covers retries, waiting on a human, pod failure recovery and payload encryption (LLM rate limits and tenant fairness stay in llm-gateway), so we do not build them ourselves.

**Replaceable:** agent-session-manager reaches Temporal only through its own interface (start, respond, reject, cancel, status), with the Temporal code in one adapter on each side. Reasons to leave later: cost and third-party vendor dependence.

**Option B, the fallback:** a state table plus a reconciler that starts a fresh executor when a session stops progressing. Each start bumps an epoch that the executor carries on every call, so a stale executor cannot take effect.

### D3. The agent never gets a secret

A network rule lets a sandbox reach only agent-network-proxy, and the sandbox holds only a placeholder token.

- **Endpoint can be reconfigured** (declared API tool, MCP server, a CLI that accepts a custom host): it is pointed at the proxy directly, in the clear on the internal network.
- **Endpoint is hardcoded:** the proxy terminates the TLS connection with a certificate it controls, swaps the placeholder for the real credential, and opens its own connection to the destination.
- **Pinned certificates or client certificates:** these fail closed and get no credential.

### D4. Engines not chosen

LangGraph as the engine: its checkpointing and `interrupt()` cover human waits, but durability is secondary to its purpose of defining agent graphs, and its scaled story leans on a commercial platform. A custom-built engine is Option B. Changing engines later is a re-platform, which is why Temporal sits behind our own interface.

### D5. Implementation language

The first version is written in Python. For the control plane at scale we lean Go: it fits Temporal's Go SDK and keeps the footprint small. Not final: it flips to Python if orchestration or the agent layer moves to a Python-first framework. At \~170 calls/sec, throughput puts little pressure on the choice. Cheap to change now, hard once code exists.

## Three hardest decisions

Each says what was rejected and what would make us reverse it.

**1. The platform runs the loop (D1).**

- Rejected: running the loop inside the sandbox, so a tenant could bring its own loop code. There the grant check shares a process with arbitrary code, so it is advisory, not a control.
- Reverse if: tenants need to bring their own loop code. That loop, and only that loop, moves into a sandbox.

**2. Temporal instead of our own state table (D2).**

- Rejected: a state table, a reconciler and an epoch on every call (Option B). It avoids a vendor on the critical path, but we would build retries, timers, heartbeats and fencing ourselves.
- Reverse if: Temporal's cost at 10x load or its operating burden outweighs building those parts, or workflow versioning proves unmanageable for sessions that wait days.

**3. The proxy is the only place a credential exists (D3).**

- Rejected: giving the sandbox a scoped secret (environment variable or mounted file) and scrubbing its output. One leak path, such as a command that prints its environment, defeats it.
- Reverse if: pinned-certificate, gRPC or raw-TCP tools turn out to be common, so the proxy can inject into too few calls. Credential-needing tools would then move into proxy-run wrappers instead of running in the sandbox.

## Trade-offs and our position

| Trade-off | Position | Breaks when |
| --- | --- | --- |
| One long-lived process per agent vs stateless workers replaying an event log | Stateless workers replaying Temporal history. A session is a workflow, so a dead worker is a retry and a session waiting two days holds nothing. | The history grows too large (continue-as-new should carry a pointer, not the history) or workflow code changes under running sessions (needs versioning). |
| Per-call vs per-agent warm vs shared pool of sandboxes | One sandbox per session, created on the first code tool call in the tenant's namespace and released when idle. Files persist across calls, and only sessions that run code pay the cold start. | A tenant needs a control on every command. Code then moves to a per-call sandbox dispatched by the loop. A shared pool is rejected because it mixes tenants. |
| Authorization at the gateway vs at the tool vs compiled into the tool schema | Two enforced checks. The executor checks the agent's grants before dispatch, and the proxy checks every destination again, because code in a sandbox never passes through the executor. Hiding tools from the model's schema only reduces noise and is never a control. | The grants are wrong or stale. Both checks read the pinned agent version from agent-crud-service. |
| Kubernetes Jobs or CRDs per run vs a scheduler on a workflow engine | A workflow engine. A Job per run pays a pod start per session and cannot wait days without holding a pod. A CRD and operator would mean writing the timers, retries and fencing ourselves. | Temporal is dropped (see decision 2). A custom resource would then fit sandboxes, not sessions. |

## Sandbox design

Arbitrary code and CLIs (Python, Node, Bash, pandoc, gh, git, jq, curl) run in a sandbox that the loop reaches only through sandbox-controller.

- **Isolation technology: to be decided** Untrusted code must not share the node's kernel with other tenants' workloads, so plain containers with seccomp are not enough. The candidates are a user-space kernel such as gVisor and microVMs such as Kata or Firecracker; WebAssembly is ruled out because pandoc, gh and git do not run in it. The choice is deferred (see Future work), and the rest of this design holds for either.
- **Filesystem:** read-only root image, a size-limited writable workspace restored from the object store, a size-limited tmpfs, no host mounts and no Kubernetes service account token.
- **Network:** default-deny. Egress only to agent-network-proxy, ingress only from agent-executor. The cloud metadata endpoint, the Kubernetes API and other namespaces are unreachable.
- **Limits:** CPU, memory, disk and process-count limits, non-root user, all capabilities dropped, default seccomp profile. The pod's active deadline equals the session deadline, so Kubernetes kills it even if every platform component is down. Each command also has its own timeout, enforced by killing its process group.
- **How gh gets a token without the agent reading it:** the sandbox holds a placeholder token. gh is pointed at the proxy if it accepts a custom host (an open question below), or its HTTPS traffic goes through the proxy's certificate mechanism (D3). The proxy swaps in the tenant's real token, so the real value never enters the sandbox or the model context.
- **Cold start:** paid once per session that runs code, not per call. Images are pre-pulled on the sandbox node pool. Not yet measured.
- **If a sandbox is compromised:** the attacker gets that session's workspace files, a placeholder token, and the ability to call the proxy within that session's grants and rate limit. Not other tenants (namespace and network rules), not the secrets (they live in the proxy), and not the cluster (no token, no route). Detection: denied-egress counts, anomalies in the proxy's audit entries, and the sandbox's own exec log. Response: sandbox-controller deletes the pod, the session continues with a fresh sandbox (the model is told its files may be gone), and the credential names the session used are rotated if the audit shows misuse. A kernel-level escape would expose one node, so sandbox nodes are a separate, tainted pool that can be drained.

## Security model

A compromised component exposes only its own narrow privilege, because no component holds more than one of: cluster access, secrets, or the loop.

- **Tenant isolation:** sandboxes run in the tenant's namespace, credentials are per tenant, and the proxy checks every destination against the session's grants.
- **Sandbox:** resource limits, the session deadline as a hard kill, and a network rule that lets only agent-executor reach it and lets it reach only the proxy.
- **Caller identity:** the proxy never trusts what a request claims. A sandbox is identified by its registered network address, an executor by session id and current attempt number.
- **Blast radius:** sandbox-controller never sees a secret or runs code, the proxy never touches the cluster, and the executor does neither.
- **Audit:** credential names are logged, never values. Responses are scrubbed before they are returned or stored.

### Data security

Every store is encrypted at rest, tenant data is isolated per tenant, and credentials appear in none of them.

| Where | What it holds | How it's secured |
| --- | --- | --- |
| Temporal (workflow history) | Workflow inputs and outputs, signals, human responses | Payloads encrypted with a key we control before they reach Temporal, so it stores only ciphertext. Workflows separated per tenant. Secret names only, never values. |
| Object store | Files an agent generates | Encrypted at rest, isolated per tenant |
| Session log | Full record of the loop: model responses, tool calls, results | Tenant-isolated; read and written only by agent-executor |
| Audit store | Call-by-call trail | Append-only; credential names only, responses scrubbed; retention deferred |
| Trace store | Logs, traces, metrics | No PII: ids only (tenant, agent, session, user id), never message or file content |
| agent-crud-service database | Agent definitions, Agent-Env, grants | Tenant-scoped; references secrets by name only |
| secret-manager | Credential values | Only the proxy can call it; values are never logged or returned to the executor or a sandbox |
| Sandbox disk | Working files during a run | Ephemeral, in the tenant namespace, destroyed at stop or deadline after files are flushed to the object store |
| LLM provider, via llm-gateway | Prompts and responses | Zero data retention required of the provider; every call goes through llm-gateway; credentials never enter the model context |

The target is per-tenant encryption keys; the MVP uses shared keys. Service-to-service hops inside the cluster are unencrypted for the MVP (the sandbox-to-proxy hop is in the clear by design for reconfigured tools).

## Data model

A Session is pinned to one Agent-Version, triggered by one User, and may have a parent Session when an agent calls another agent as a tool. Secrets appear only by name; no value is stored in any table below. Agent-Env is a field on Agent-Version, not its own entity.

| Entity | Key fields | Owner |
| --- | --- | --- |
| Tenant | id, name, budget | auth / user-management |
| User | id, tenant | auth / user-management |
| Agent | id, tenant, current version | agent-crud-service |
| Agent-Version | agent, version, model, system instructions, files, agent\_env | agent-crud-service |
| Grant | agent version, kind (api, cli, agent, destination), target, secret name | agent-crud-service |
| Secret | tenant, name | secret-manager (value never leaves it) |
| Session | id, tenant, agent, pinned version, triggered by, parent session, status, deadline, step cap, cost totals (epoch in Option B only) | agent-session-manager; Temporal workflow holds durable state |
| Log-Entry | session, step, type, payload | session log (agent-executor only) |
| Audit-Entry | session, step, tenant, agent, triggering user, kind, credential name, time | audit store (executor and proxy write) |
| Sandbox | id, session, network address | sandbox-controller, short-lived |
| Workspace-File | session, path | object store |
| Usage-Record | session, source (llm-gateway, sandbox, proxy), amount, day | summed by the rollup job |

## Life of a run

A run is a loop of model call, check, tool call, record, repeated until the agent finishes, needs a human, or hits its step cap.

1. The client sends the agent id and input to ingress, which authenticates the caller and resolves the tenant.
2. agent-session-manager checks the tenant quota, creates the Session pinned to the agent's current version with a deadline and step cap, and starts the Temporal workflow.
3. agent-executor loads the agent definition and, on a resume, the session log.
4. It calls the model through llm-gateway, checks the requested tool against the grants and step cap, and writes to the session log and audit store.
5. For a code or CLI tool, it asks sandbox-controller for a sandbox if none exists, restores workspace files, sends the command and reads the result.
6. For an API tool, it asks the proxy to make the call; the proxy injects the credential and returns a scrubbed result. For an agent-as-tool call, it starts a child session.
7. When the agent needs a human, the workflow waits with no executor and no sandbox until a response signal, a rejection, or the deadline.
8. On exit, it flushes workspace files to the object store and stops the sandbox.

## What an agent is at runtime

A running agent is one Temporal workflow: a record of events on the Temporal server, not a pod or a table row. Executor pods are interchangeable and hold no session state. A pod per agent would cost a pod for every waiting agent, and a table row would mean writing the timers, retries and recovery ourselves.

- **Placement:** none. Any executor with a free slot picks up the next task, and a replacement worker replays the history.
- **Pause and resume:** a human reply or rejection is a Temporal update with a validator, so the caller learns at once whether it was accepted (accepted, wrong step, session over, or no worker). Waiting holds no executor and no sandbox.
- **Timeout:** the workflow checks the session deadline at each step boundary and caps each human wait by the time left. Temporal's own execution timeout is a longer backstop, and the sandbox pod has its own active deadline.
- **Cancellation:** a stop signal is acted on at the next step boundary, so a running tool call is never cut off. Cleanup stops the sandbox.

## The tool call path

From the model emitting a tool call to the result entering context. Bracketed labels mark where each control happens.

1. The model's reply reaches the executor through llm-gateway as a requested tool and arguments. The model has seen tool names and arguments, never a credential.
2. **\[authorization 1\]** The executor checks the tool against the grants of the session's pinned agent version, and the step cap. A tool that is not granted is not called: the model is told "denied".
3. **\[log 1\]** The executor writes an audit entry: agent, tenant, triggering user, session, step and tool.
4. API tool: the executor sends the request to the proxy with an idempotency key (session and step) and the attempt number. The proxy identifies the caller itself (it does not trust the request), **\[authorization 2\]** checks the destination against the grants and the tenant's rate limit, **\[credential injection\]** fetches the credential by name from secret-manager and adds it to the outbound request, sends it, scrubs the response, and **\[log 2\]** writes an audit entry with the credential's name only.
5. Code or CLI tool: the executor asks sandbox-controller for a sandbox if the session has none, and sends the command in. **\[log 3\]** The sandbox's exec log records the command. Any network call the code makes goes only to the proxy, which applies the checks in step 4, swaps the placeholder token for the real one and writes its audit entry.
6. The result returns to the executor, which writes it to the session log and appends only the scrubbed result to the model's context. At no step does the model, the executor or the sandbox hold a credential value.

## Scaling and cost

**Per agent and shared.** Per agent: one workflow's history, and a sandbox only while it runs code. Shared: executors, the proxy, llm-gateway, session-manager and the stores.

**Mapping 1000 agents to nodes.** Most agents wait on a model or a human, so the load is the call rate, not the agent count. Concurrent calls = call rate × call duration. At \~170 tool calls/s and an assumed average of 5 s per call, about 850 calls are in flight. If one executor runs about 100 at a time, that is about 9 executors, and about 90 at 10x. Executors are small, I/O-bound pods on ordinary nodes. Sandboxes are the heavy part: a separate tainted node pool sized by the number of sessions holding a sandbox times their requests, overcommitted because they are mostly idle. These numbers are assumptions, not measurements.

**Temporal load (estimate).** One loop step is a model call and a tool call, each about 3 events, plus the workflow tasks between them: roughly 10 events per step. At \~170 steps/s that is on the order of 1,700 events/s, and about 17,000 events/s at 10x, which needs a sharded Temporal cluster. Not measured.

**Idle agents cost near zero.** An agent waiting two days for a human is a timer and a stored history. It holds no executor and no sandbox, and its workspace files sit in the object store.

**Bursts.** 300 agents at 9am pass the tenant's admission quota, then queue as Temporal tasks and are served as executors scale on task-queue backlog. The sandbox node pool scales more slowly, so a small buffer of spare capacity covers the first minutes. Nothing fails because it is queued.

**LLM rate limits, shared fairly.** llm-gateway holds the single provider quota. Each tenant gets a token bucket, weighted by plan. Under contention the gateway serves tenants in weighted fair order, a tenant can borrow unused capacity, and a call a human is waiting on goes first. When the provider limit is hit the gateway answers "retry after" and the executor's retry honours it, so sessions slow down instead of hammering the provider.

## Kubernetes shape

- **Namespaces:** a platform namespace (session-manager, executors, proxy, sandbox-controller, llm-gateway); one namespace per tenant for sandboxes, each with a ResourceQuota, a LimitRange and a default-deny NetworkPolicy; Temporal as its own cluster or a hosted service.
- **Executors:** a Deployment scaled on task-queue backlog. A node drain or deploy sends SIGTERM, the worker stops taking new tasks and lets the running tool call finish within the pod's termination grace period, and a PodDisruptionBudget limits how many go at once. A call that outlives the grace period is cancelled and retried on another worker.
- **Sandboxes:** pods with a sandboxing RuntimeClass (technology to be decided) and an active deadline, in a tainted node pool. Only sandbox-controller can create them.

## Observability and cost

Every component tags traces, logs and metrics with tenant, agent, session and triggering user; the session id is the trace id and the step number is the span.

| Question | Source |
| --- | --- |
| What is agent X doing now? | Session status, latest session log entry, worker heartbeat |
| What happened in this run? | The session's trace, plus the audit record for each call |
| What has agent X or tenant Y cost? | Usage records from llm-gateway, sandbox-controller and the proxy, summed per tenant, agent and day by the rollup job |
| Is a tenant over budget? | Budget threshold on the rollup; session-manager then refuses new runs at admission |

## Failure modes

| Failure | Detection | Recovery |
| --- | --- | --- |
| Node or pod lost during a tool call | Missed heartbeats (a few seconds) | Temporal retries the call on another worker. Fencing rejects the old attempt and the idempotency key stops a repeat. An idempotent tool runs again; a non-idempotent tool that had started reports "outcome unknown" to the model instead of running twice. |
| Worker frozen or partitioned, then wakes (zombie) | Its attempt number is lower than the winner's | The tool service or proxy rejects its call and its result. Known limit: a worker frozen after the check and before its effect can still land that effect late. |
| Node drain or deploy | SIGTERM; the pod disruption budget | The running call finishes within the grace period. A longer call is cancelled and retried, so a non-idempotent one ends as "outcome unknown". Changing workflow code under running sessions needs versioning (see What we cut). |
| Poison agent looping on tool calls | The step cap per session; the proxy's per-tenant rate limit; the budget threshold in the usage rollup | The session ends as "step\_cap" and the tenant's slot is freed. An operator sees the status and counters. |
| Tool call that never returns, or runaway code | Activity timeout; the sandbox's active deadline | The call times out and is retried a bounded number of times, then reported to the model as an error (or "outcome unknown" for a non-idempotent tool) and the session continues. The sandbox pod is killed at its deadline. |
| Sandbox lost mid-session | The next code call finds no sandbox | A new one is created and workspace files are restored from the object store. The model is told its earlier files may be gone. |
| Temporal or the model provider unavailable | The API answers 503; model calls return rate-limit errors | Sessions pause and resume without loss when Temporal returns. For the provider, the gateway queues per tenant and executors back off. |

## Risks and open questions

Four items are open.

- **Session log vs Temporal history.** Temporal's history may replace the session log for resume. The audit store stays separate either way.
- **Cross-tenant loop bugs.** Shared executor code can cross tenants. Per-tenant worker pools or namespaces are undecided.
- **Proxy as a chokepoint.** It must stay stateless and horizontally scaled.
- **Leaving Temporal with sessions in flight.** Drain them or migrate them; undecided.

## Other documents

- user-flow-diagram.md : this covers the different user flow&#32;
- Problem-Statement.MD : For the actual problem statement.&#32;
- how-does-network-calls-work.MD : Details on how the agent will make network calls via proxy layer.&#32;

## Future work

None of these is needed for the first version. These are what a production version needs that this design does not address. Each was left out because it does not change the architecture, and the first version's job is isolation, durability and attribution. The design leaves room for each without a redesign.

| Item | Status today | What it would change |
| --- | --- | --- |
| Compliance target (SOC2, HIPAA, FedRAMP) | Not chosen; not required for the first version | Sets audit retention and legal hold, key management and access reviews. May change the data security table. |
| Multi-region support | Not required for the first version | Decides where Temporal, the stores and sandboxes run, and whether a tenant lives in one region or several. |
| Data residency | Not required for the first version | Workflow history, session log, audit store, object store and LLM calls would have to stay in the tenant's region. Tenant would need a region field. |
| Availability target and per-tenant tiers | Not set | Temporal and the proxy sit on every session's path, so they set the ceiling. Tiers would affect quotas and rate limits. |
| Audit retention, residency and legal hold | Deferred (AUDIT-2) | Retention rules and legal hold for the audit store. |
| Per-agent and per-model rate limits | Per-tenant only today | Extra limit dimensions in llm-gateway and the proxy. |
| Credential injection beyond HTTP | gRPC relay not built; raw TCP has no credential slot (PROXY-1) | A gRPC relay in the proxy. Raw TCP stays without credentials. |
| Tenant-supplied loop code | Not supported | That loop would run inside a sandbox, under the same grant and network rules as any tenant code. |
| Alert routing, dashboards, rollup schedule | Not designed | Operator tooling on top of the trace store and usage rollup. |
| Sandbox isolation technology | To be decided: gVisor (user-space kernel) or Kata or Firecracker (microVMs). Plain containers are ruled out. | Sets cold start, cost per sandbox, node requirements (microVMs need nested virtualization or bare metal) and which syscalls and CLIs work. The rest of the design does not change. |
