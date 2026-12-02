# Large context: proposal for discussion

Status: **draft, for discussion. Nothing here is built.** Follows [PR #29](https://github.com/gsagrawal/agentic-orchestration/pull/29) (the model's context is read from the session log). Tracked as SLOG-3 in [poc-vs-production.md](poc-vs-production.md).

## 1. The problem

After PR #29 the model activity reads the whole conversation from the session log and sends all of it to the model on every step. Two things go wrong in a long session:

- **It stops fitting.** The conversation outgrows the model's context window and the call fails.
- **It costs more every step.** Each step re-sends everything before it.

Most of the size is usually tool output (file contents, command output), not the chat.

## 2. Principles

1. **The log is never changed.** It keeps everything in full, for audit and debugging. Only the *view* sent to the model is reduced.
2. **The same log gives the same view.** A retried step after a crash must show the model the same thing. Anything non-deterministic (a summary) is computed once and stored in the log.
3. **Model-agnostic.** We will use different LLMs, so no policy may depend on one provider's features. Each model's window and token counting come from configuration.
4. **The workflow is not involved.** It still says "call the model for step N". Everything below lives in the context-building step of the model activity.
5. **Never split a tool request from its result,** and always keep the first message (the task).

## 3. Flow (per step)

1. Read the full conversation from the log (as today).
2. Cap any single oversized tool result (phase 1) or replace it with a stub (option A).
3. Count tokens and compare with the model's budget.
4. If over budget, drop the oldest messages until it fits, and insert a marker ("N earlier messages omitted"), or use a stored summary instead (option B).
5. Call the model with that view.
6. Write the reply and any tool result to the log in full, as today.

## 4. Proposals

### Phase 1: token budget, drop oldest, size cap (recommended first)
- A per-model budget (window minus room for the reply and a safety margin).
- Token counting behind an interface: a cheap approximation by default (characters / 4 plus a margin of 10-20%), exact counts where a provider offers them.
- Drop the oldest messages first, keep the first message, and add the visible marker so the model knows it is missing history.
- A size cap on a single tool result: keep the first part, say how much was cut. The full result stays in the log.
- Deterministic, no extra model call, simple to test.
- **Known limitation (the TODO):** dropped detail is gone from the model's view. Options A and B reduce that.

### Option A: stubbing, with a way to get the original back
- A big or old tool result is replaced in the view by a short note: size, a short preview, and how to fetch it.
- A `read_result(step)` tool reads that one log entry (optionally a slice). It goes through the normal grant check and audit.
- By size (stub as soon as it is large) or by age (stub results older than the last few steps), or both.
- Nothing is lost, and no model call is needed. Cost: the model must realise it needs the result and spend a step asking for it.
- Same idea as: Anthropic's context editing (clearing old tool results), OpenHands observation masking, Manus "restorable compression".

### Option B: summaries
- When old messages would be dropped, a model call summarises them. The summary is stored in the log as its own entry (a new kind), once, and then used in place of those steps.
- Keeps the gist of a long session, not just the recent part. Lossy: IDs, exact values and error text can be paraphrased wrongly.
- Needs decisions: which model writes it (a cheaper one?), what it must preserve, and how it is scrubbed and retained (it is derived from content that was already scrubbed).
- Same idea as: Claude Code's auto-compaction, LangChain summary-buffer memory.

### Not proposed now
- Provider-native context management (usable later behind the gateway as an optimisation, never as the baseline).
- Long-term memory layers (Letta, Mem0) and subagents: separate features.
- Adopting an agent framework for this: our platform owns the loop, durability and log, which a framework would duplicate.

## 5. Comparison

| | Phase 1: budget + cap | A: stubbing | B: summaries |
|---|---|---|---|
| Extra model call | No | No | Yes |
| Deterministic on retry | Yes | Yes | Yes, once stored |
| Loses information for the model | Yes (dropped, visibly) | No (fetch on request) | Some (lossy) |
| Handles one huge result | Yes (cap) | Yes | No (needs the cap) |
| Effort | Small | Medium | Larger |

## 6. Recommendation

1. Build **phase 1** first. It is small, deterministic, and covers most sessions.
2. Look at real sessions. Add **A** if agents need truncated detail back, and **B** if sessions still outgrow the window after the size cap removes the biggest items.
3. Do not build B before the size cap exists: the first very large result would break the session before any summary happens.

## 7. Open questions

1. Which models come first? It tells us how rough the token approximation may be.
2. Is losing old detail acceptable (with the marker), or must the agent always be able to fetch the original?
3. Where does the budget live: per model, per agent version, or both?
4. Size cap value: one global limit, or per tool?
5. For B: which model summarises, and is a summary treated as scrubbed content with the same retention as the entries it covers?
