# Session manager HTTP API

Login is faked. Every call carries `X-Tenant` and `X-User` headers, and they are trusted. Both must
match `[A-Za-z0-9_.-]{1,64}`, otherwise the call is refused with 422 before anything runs.

The running server serves the machine-readable version at `/openapi.json` and a browsable one (Swagger UI) at
`/docs`. A test fails if this guide lists a route that does not exist or misses one.

| Call | What it does | Errors |
|------|--------------|--------|
| `POST /sessions` `{agent_id, version, message}` | Check the quota, then start a session. Returns `201 {session_id}`. Returns `202 {session_id, status: "unknown"}` if we could not tell whether it started (see below). | 429 over quota, 404 unknown agent, 422 bad tenant or user id |
| `GET /sessions` | List all of the caller's tenant's sessions, newest first: `{sessions: [{session_id, started_by, status}]}`. Optional `?limit=` is 1 to 1000 (default 1000); there is no paging yet. No counters (GET one session for those). Another tenant's sessions are never listed. It may lag a moment behind a start. | 422 bad tenant, user or limit |
| `GET /sessions/{session_id}` | Returns `{session_id, status, counters}`. | 404 not this tenant's |
| `POST /sessions/{session_id}/replies` `{step, text}` | Answer the question the session is waiting on. | 404, 403 not the user who started it, 409 not the open step, 410 ended, 503 no answer |
| `POST /sessions/{session_id}/rejections` `{step, reason}` | Say no to that question. The session ends as `rejected`. | same as replies |
| `POST /sessions/{session_id}/messages` `{message_id, text}` | Queue a message. The model sees it at the next step boundary. A repeated id is dropped. | 404, 403, 410 |
| `POST /sessions/{session_id}/stop` | Stop at the next step boundary. | 404, 403, 410 |

## Status

`status` is one of `running`, `finished`, `failed`, `stopped`, `expired`, `rejected`, `timed_out` or
`step_cap`.

- `step_cap`: the session hit its step limit. It is neither finished nor failed.
- `timed_out`: the session ran out of time (it stopped itself, or the hard backstop fired).
- `failed`: the session itself failed, or an operator terminated it.

## Counters

`model_calls`, `tool_calls`, `tool_denied`, `tool_outcome_unknown`, `tool_errors`, `audit_unavailable` and `tool_calls_by_tool`.
`audit_unavailable` counts audit entries the stream could not take (an allowed call is then not made; a denied one stays denied). They count calls, not attempts: a tool call retried on another worker counts once. They do not count
retries, tokens or cost. If no worker can answer in time, `counters` is `null`.

## A 202 on start

It means the session may exist. `GET /sessions/{session_id}` then says `running` (it exists and counts
against the quota) or `404` (it never started). The manager keeps nothing, so there is nothing to clean up
either way. There is no idempotency key, so a client should `GET` before it posts again.

## Who may do what

Any user of the session's tenant can read its status. Only the user who started the session can reply,
reject, message or stop. This is an assumption (see `docs/design-choices.md` in the repo root). A session of another tenant
looks like it does not exist (404).
