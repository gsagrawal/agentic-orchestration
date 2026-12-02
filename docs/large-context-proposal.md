# Large context: proposal for discussion

Status: agreed order (drop, stub, summarise); each phase is its own pull request. **All three phases are built** (`agent_executor/context/`). Follows [PR #29](https://github.com/gsagrawal/agentic-orchestration/pull/29) (the model's context is read from the session log). Tracked as SLOG-3 in [poc-vs-production.md](poc-vs-production.md).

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
2. Replace an oversized tool result with a stub (phase 2). Nothing is ever cut.
3. Count tokens and compare with the model's budget.
4. If over budget, drop the oldest messages until it fits, and insert a marker ("N earlier messages omitted"), or use a stored summary instead (phase 3).
5. Call the model with that view.
6. Write the reply and any tool result to the log in full, as today.

## 4. Decided order

Agreed in discussion: **drop first, then stub, then summarise.** We do not truncate (cut) tool results: a cut can leave the model working from partial or invalid data (a half JSON, a partial listing) without it noticing.

### Phase 1: token budget, drop the oldest
- A per-model budget (window minus room for the reply and a safety margin).
- Token counting behind an interface: a cheap approximation by default (characters / 4 plus a margin of 10-20%), exact counts where a provider offers them.
- Drop the oldest messages first. Keep the first message (the task), never split a tool request from its result, and insert a visible marker ("N earlier messages omitted") so the model knows history is missing.
- Deterministic, no extra model call, simple to test.
- **Known limitation (the TODO):** dropped detail is gone from the model's view (it stays in the log). Phases 2 and 3 reduce that.
- **Known gap until phase 2:** dropping removes whole messages, so a single tool result larger than the whole budget cannot be fixed. It fails the step with a clear error that the model can read ("result too large, narrow the request"), rather than being cut.

**As built.** `agent_executor/context/` holds the budget per model (`context.toml`: window, reply reserve, safety margin; an agent version names its `model`), a token counter interface (an estimate for now: characters / 4), and `fit()`, which drops the oldest whole steps, keeps the task, and inserts the marker. The step that is retried shows the same view because the same log gives the same view. Where a single result cannot fit even alone, the model is shown a notice instead of the result (never half of it); if the task and the newest step cannot fit, the step fails for good (`ContextTooLarge`). One known cost: the view's start moves as the conversation grows, so a provider's prompt cache is of little help once dropping starts; stored summaries (phase 3) make the start stable.

### Phase 2: stubbing, with a way to get the original back
- A large tool result is replaced in the view by a short note: its size, a short preview, and how to fetch it. By size (stub when large), by age (stub results older than the last few steps), or both.
- A `read_result(step)` tool reads that one log entry, optionally a slice. It goes through the normal grant check and audit, so it is an ordinary tool call.
- Nothing is lost and no model call is needed. Cost: the model must realise it needs the result and spend a step asking for it.
- Tools that can return something huge should also paginate or take filters (a page plus a "next" cursor); that is a per-tool improvement that can happen alongside.
- Same idea as: Anthropic's context editing (clearing old tool results), OpenHands observation masking, Manus "restorable compression".

**As built.** Opt-in per agent: only an agent that holds the `read_result` tool is shown stubs (otherwise a stub would promise a way back the agent does not have). A tool result larger than `stub_over_tokens` is stubbed once it is older than `keep_full_steps` steps; the newest results are shown whole however large, because the model has just asked for them. A stub keeps the message's shape (role, step, tool, status) and replaces the value with its size, a short preview and how to read it. A result that cannot fit even alone becomes a stub too, instead of the phase 1 notice. `read_result {"step": n, "offset": k}` is run by the executor itself (the tool service has no access to the log): it reads that session's own earlier result from the log (the scrubbed copy), returns at most `fetch_chars` characters, and says where the next part starts, so reading a huge result is paged. It goes through the same grant check and audit as any tool, and a read is safe to retry. Only successful results are stubbed; a failed or denied one is small and the model needs it.

### Phase 3: summaries
- When old messages would be dropped, a model call summarises them. The summary is stored in the log as its own entry (a new kind), once, then used in place of those steps, so a retry shows the same thing.
- Keeps the gist of a long session, not just the recent part. Lossy: IDs, exact values and error text can be paraphrased wrongly.
- Needs decisions: which model writes it (a cheaper one?), what it must preserve, and how it is scrubbed and retained (it is derived from content that was already scrubbed).
- Same idea as: Claude Code's auto-compaction, LangChain summary-buffer memory.
- Only if real sessions still outgrow the window after phases 1 and 2.

### Not proposed now
- Provider-native context management (usable later behind the gateway as an optimisation, never as the baseline).
- Long-term memory layers (Letta, Mem0) and subagents: separate features.
- Adopting an agent framework for this: our platform owns the loop, durability and log, which a framework would duplicate.

**As built.** A summary is a new log entry kind (`summary`, migration 0003), stored once and used from then on. When what the model would be shown reaches `trigger_fraction` (80%) of the budget, every step older than the newest `keep_recent_fraction` (40%) is summarised in one go, so the next summary is many steps away, not one. A summary stands in for all the steps up to its own (it is made from the previous summary plus the steps since), so the context holds at most one; the task (first message) is never summarised and the newest finished step never is either. The model sees: the task, the summary, and what came after it. The log still holds every original message.
- **Retry-safe.** The last step a summary covers is worked out from the log alone, and the summary is keyed by it (a negative position, `-(step+1)`, which cannot collide with any step's entries and needs no renumbering), so a step retried after a crash finds the stored summary instead of paying for a second one. If the summarising model fails, nothing is stored and the step is retried like any failed model call.
- **Which model writes it** is a setting (`[summaries] model`, empty: the agent's own model); the summariser's own input is fitted to that model's window.
- **Scrubbed** like everything a tool did: a summary is derived text that can repeat what a tool printed, so it is stored scrubbed (it is not replayed verbatim, unlike a model reply).
- **Stable prefix.** Because a summary is stored once and the view after it only grows, the start of the context stays the same for many steps, which gives a provider's prompt cache something to hold on to (dropping alone does not).
- The phase 1 dropping remains as the last resort, and keeps the summary pinned.
- The summary text is not audited (the audit trail records tool calls). The FAKED model writes a deterministic description; a real gateway has to implement `summarize`.

## 5. Comparison

| | 1: budget, drop oldest | 2: stubbing | 3: summaries |
|---|---|---|---|
| Extra model call | No | No | Yes |
| Deterministic on retry | Yes | Yes | Yes, once stored |
| Information the model loses | Dropped messages (marked) | None (fetch on request) | Some (lossy) |
| Handles one huge result | No: fails with an error | Yes | No |
| Effort | Small | Medium | Larger |

## 6. Recommendation

Build in the order above, one pull request each. Look at real sessions between phases: if phase 1 is enough, stop; add phase 3 only if sessions still outgrow the window.

## 7. Open questions

1. Which models come first? It tells us how rough the token approximation may be.
2. Is losing old detail acceptable (with the marker), or must the agent always be able to fetch the original?
3. Where does the budget live: per model, per agent version, or both?
4. Phase 2: the size above which a result is stubbed (one global limit or per tool), and whether to also stub by age.
5. For phase 3: which model summarises, and is a summary treated as scrubbed content with the same retention as the entries it covers?
