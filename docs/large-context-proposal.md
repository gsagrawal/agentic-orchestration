# Large context: how the model's context is kept within its window

Status: built, in three pull requests, in the order we agreed (drop, stub, summarise). The code is `agent_executor/context/`; the settings are `agent_executor/context/context.toml`. Follows [PR #29](https://github.com/gsagrawal/agentic-orchestration/pull/29) (the model's context is read from the session log). Open work is tracked as SLOG-3 in [poc-vs-production.md](poc-vs-production.md).

## 1. The problem

After PR #29 the model activity reads the whole conversation from the session log and sends all of it on every step. In a long session:

- **It stops fitting.** The conversation outgrows the model's context window and the call fails.
- **It costs more every step.** Each step re-sends everything before it.

Most of the size is usually tool output (file contents, command output), not the chat.

## 2. Principles

1. **The log is never changed.** It keeps everything, in full, for audit and debugging. Only the *view* sent to the model is reduced.
2. **The same log gives the same view.** A step retried after a crash shows the model what it showed the first time. Anything that is not deterministic (a summary) is made once and stored in the log.
3. **Model-agnostic.** The platform uses different LLMs, so no policy depends on one provider's features. Each model's window comes from configuration, and token counting sits behind an interface.
4. **The workflow is not involved.** It still says "call the model for step N". Everything here is in the model activity.
5. **Nothing is cut in half.** A tool call is never separated from its result, the first message (the task) is always kept, and a result is shown whole, as a stub that says what it hides, or not at all. We do not truncate: a cut can leave the model working from partial data (half a JSON document) without noticing.

## 3. Flow of one model call

1. Read the conversation from the log: every entry before this step, and the messages that arrived just before it.
2. If summaries are on and the conversation has reached 80% of the budget, make a summary of the early steps (or find the one a first attempt stored) and use it in their place.
3. For an agent that holds `read_result`, replace each large, old tool result with a stub.
4. Fit what is left to the budget: drop the oldest whole steps, with a visible marker. If one result alone is too large, show a stub (or a notice, for an agent without `read_result`).
5. If the task and the newest step still do not fit, the step fails for good (`ContextTooLarge`). No retry can make them smaller.
6. Call the model with that view. Its reply and any tool result are written to the log in full, as before.

| Step of the code | Where |
|---|---|
| Reads the log and runs steps 2 to 5 | `context/builder.py` (`ContextBuilder`, called from `Activities.call_model`) |
| Messages from log entries | `session_log/context.py` (`build_context`; `Message` is the message type) |
| Budget and settings | `context/config.py`, `context/context.toml` |
| Token counting | `context/tokens.py` |
| Dropping, notices | `context/window.py` (`fit`) |
| Stubs and `read_result` | `context/stub.py` |
| When to summarise, and from what | `context/summary.py` |

## 4. The three phases

### Phase 1: a token budget, dropping the oldest

- A per-model budget: the window, less room for the reply, less a safety margin (the count is an estimate). An agent version names its `model`; an unknown name gets the default limits.
- Token counting is an interface. The default estimate is characters / 4 plus a per-message amount; a provider's own tokenizer can replace it without touching the callers.
- `fit()` drops the oldest whole steps, keeps the task, and inserts a marker ("N earlier messages are not shown") so the model knows the history is incomplete.
- A single result larger than the whole budget is replaced by a notice (never cut). If the task and the newest step cannot fit, the step fails with `ContextTooLarge`.
- Cost: dropped detail is gone from the model's view (it stays in the log). The start of the view moves as the conversation grows, so a provider's prompt cache helps little once dropping starts.

### Phase 2: stubs, with a way to read the original back

- Opt-in per agent: only an agent that holds the `read_result` tool is shown stubs (otherwise a stub would promise a way back the agent does not have).
- A successful tool result larger than `stub_over_tokens` is stubbed once it is older than `keep_full_steps` steps. The newest results are shown whole however large. A failed or denied result is small and the model needs it, so it is never stubbed.
- A stub keeps the message's shape and replaces the value with its size, a short preview and how to read it.
- `read_result {"step": n, "offset": k}` is run by the executor itself (the tool service cannot reach the log). It reads that session's own earlier result (the scrubbed copy), returns at most `fetch_chars` characters and says where the next part starts, so a huge result is read in pages. It goes through the same grant check and audit as any tool, and a read is safe to retry.
- Cost: the model must notice it needs the result and spend a step asking for it. Tools that can return something huge should also paginate; that is a per-tool improvement.
- Similar ideas elsewhere: Anthropic's context editing, OpenHands observation masking, Manus "restorable compression".

### Phase 3: summaries

- A summary is a log entry of its own (kind `summary`, migration 0004), written once and used from then on.
- When what the model would be shown reaches `trigger_fraction` (80%) of the budget, every step older than the newest `keep_recent_fraction` (40%) is summarised in one go, so the next summary is many steps away. A summary stands in for all the steps up to its own (it is made from the previous summary plus the steps since), so the context holds at most one. The task and the newest finished step are never summarised.
- **Retry-safe.** The last step a summary covers is worked out from the log alone, and the summary is stored under a position derived from it (`-(step+1)`), so a retried step finds it and does not pay for a second summary. If the summarising model fails, nothing is stored and the step is retried like any failed model call.
- **Which model writes it** is a setting (`[summaries] model`; empty means the agent's own). The summariser's own input is fitted to that model's window.
- **Scrubbed** like everything a tool did: a summary can repeat what a tool printed, so it is not replayed verbatim.
- **Stable start.** Because a summary is stored once and the view after it only grows, the start of the context stays the same for many steps, which a provider's prompt cache can use.
- Dropping (phase 1) remains the last resort and keeps the summary pinned.
- Lossy: identifiers, exact values and error text can be paraphrased wrongly. Similar ideas elsewhere: Claude Code's auto-compaction, LangChain summary-buffer memory.

### Not built, on purpose

- Provider-native context management: usable later behind the model gateway as an optimisation, never as the baseline.
- Long-term memory layers (Letta, Mem0) and subagents: separate features.
- An agent framework for this: the platform owns the loop, durability and log, which a framework would duplicate.

## 5. Comparison

| | 1: budget, drop oldest | 2: stubs | 3: summaries |
|---|---|---|---|
| Extra model call | No | No | Yes (rarely) |
| Same view on retry | Yes | Yes | Yes, once stored |
| What the model loses | Dropped messages (marked) | Nothing: it can read the original back | Some (lossy) |
| Handles one huge result | A notice; the model cannot get it back | Yes | No |

## 6. Still open

1. **Nothing here has been measured on a real model.** The token count is an estimate, the summaries come from a FAKED model (the model gateway has no `summarize` yet), and the numbers in `context.toml` are assumptions. Real sessions should set the thresholds, and show whether a summary keeps what the work needs.
2. Which models come first: it tells us how rough the estimate may be, and where a provider's own count is worth adding.
3. Stub by size and age is global; a per-tool limit is not built.
4. A summary is not audited (the audit trail records tool calls); decide whether it must be.
