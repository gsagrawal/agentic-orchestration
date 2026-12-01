# User flow diagrams

The pictures for the design in [DESIGN.pdf](../DESIGN.pdf): who talks to whom when an agent is managed, a run starts, and a human answers a waiting session. The services, decisions and security model are in the design doc, not here.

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

The split that matters most: agent-executor runs the loop but holds no cluster permissions and never touches a secret; sandbox-controller is the only thing with cluster permissions; agent-network-proxy is the only thing that touches a credential. The sandbox can reach only the proxy and holds only a placeholder token. "External service" is reached only through the proxy, whether the call came from a declared API tool or from code in the sandbox. The three flows below walk through this picture. The proxy reaches a hardcoded HTTPS endpoint by terminating TLS with its own certificate (design doc, D3); the diagrams show only the reconfigured-endpoint case.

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
        EX->>CRUD: is this tool allowed? (not granted: the model is told "denied")
        EX->>AUDIT: write call record (agent, tenant, user, session, step, tool)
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

    Note over TMP: Workflow is "waiting" (an update or the deadline timer will wake it) - no executor, no sandbox
    alt human responds before the deadline
        H->>ING: submit response
        ING->>SM: forward response
        SM->>TMP: update with the response (validator checks the session, step and user)
        TMP-->>SM: accepted, or refused (wrong step, session over, no worker)
        SM-->>H: result at once
        TMP->>EX: hand the work to a worker
        Note over EX: continues the loop (same pinned Agent version),<br/>rebuilding context from the session log, continuing from Flow 2.<br/>A sandbox is only (re)created, lazily, if a code tool call needs one.
    else human rejects
        H->>ING: submit rejection
        ING->>SM: forward rejection
        SM->>TMP: update with the rejection
        TMP-->>SM: accepted, workflow ends as "cancelled"
    else deadline passes with no response
        TMP->>TMP: timer fires (each human wait is capped by the time left), workflow ends as "expired"
    end
```

A message or a stop from the client is a Temporal signal. The loop acts on it at the next step boundary, so a running tool call is never cut off.
