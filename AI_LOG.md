# AI Usage Log

## Tools and models used

| Tool | Model | Used for |
|---|---|---|
| Claude Code | Opus | Devil's advocate on the design and code, brainstorming |
| Claude Code | Sonnet 5.5 | Writing code, writing documents |

## Log

| # | What you asked AI to do | What it produced | What you did with it |
|---|---|---|---|
| 1 | Discuss requirements, starting from the problem statement. | Several suggestions. It highlighted the critical requirements around scale and security. | Used them as the base for the design proposal. |
| 2 | Discuss the language choice (Go vs. Python) and which language suits which service. | A brainstorm of the trade-offs per service. | Used Python for the current scheduler implementation, but my own choice would be Go: better performance and a very small memory footprint. |
| 3 | Propose a high-level design. | A very complex design, full of jargon and many services. | Overrode it completely. After an hour of debate I wrote my own set of services and models and asked the AI to write the design from them. |
| 4 | Discuss the design in detail. | Many suggestions that improved several sections, such as a separate sandbox manager service. | Accepted the ones that helped and kept discussing the rest. |
| 5 | Write the design document. | First draft: .md files with a poor structure. | Gave feedback several times. In the end it created an artifact file. |
| 6 | Play devil's advocate on the design. | Pointed out errors and gaps in the design. | Fixed them, again with AI help. |
| 7 | Propose how to stop secrets reaching the agent, especially in tool calls. | A network proxy that holds the real credentials. It flagged problem cases (gRPC, raw TCP, HTTPS) and how complex this is. | Accepted the proxy. Recorded gRPC and TCP as known limitations. I had only thought about connectors, not network calls from code. |
| 8 | Decide where the agent loop runs. | It pushed for running the whole loop in the sandbox, in case tenants bring their own loop code. | Rejected. We write the loop, so the platform runs it. Only the code tool runs in a sandbox, so no sandbox sits idle while an agent waits. |
| 9 | Decide how to build agent-session-manager: Temporal or a state table. | It strongly favoured a custom solution on a state table, with epochs. | Chose Temporal for faster delivery, fewer bugs and less maintenance. |
| 10 | Brainstorm which slice of the system to build first, and which would be faster. | It leaned towards sandbox execution: the scheduler would take longer, while execution could be done in 2-3 hours. | Picked the scheduler anyway, because I found that problem more exciting. |
| 11 | Build the scheduler and runtime on Temporal with tests, review the PR and fix issues until satisfied, then refactor into a proper structure. | The code, bug fixes it found itself, and many tests covering all scenarios. | Accepted, with a note that the design still needs improving. |
| 12 | Improve the code design and write more demo cases (I gave explicit asks for each). | It made the design changes and generated the demo cases. | Accepted. |
| 13 | Final review of the code and design. | Suggested several small changes and pointed out a few missing pieces. | Reviewed them and fixed them (15 minutes). |
| 14 | Design the database for the session log and audit log: scale numbers, options, and whether the audit writer should be Postgres or Parquet on S3. | It estimated the load from the design's numbers, then corrected itself after I questioned it: audit does not need ClickHouse or Snowflake yet, and the agent waits for the broker's ack, not the writer's. It explained why S3 cannot be appended to and what a Parquet writer needs. | Chose two independent consumers of one stream: build the Postgres consumer first, and leave the S3 Parquet archive for later. Wrote it up in docs/database-design.md. |
| 15 | Build the session log, an audit publisher interface with a file fake, a separate Postgres audit-writer service and a Kafka publisher and reader (Docker for Postgres and Kafka, Alembic for changes). Review each, fix, and repeat; one pull request for each. | Four stacked pull requests (#25 to #28), about 280 unit tests, and many review rounds that kept finding real problems: a retry that told the model a tool call was not made when it had run, a writer that one bad event could wedge for ever, daily partitions that failed on a fresh install, a purge that could delete a running session. Two actions were blocked by the safety checks (running a downloaded Kafka broker, a force-push), and it stopped instead of working around them. | Accepted the design and the fixes, kept the real-broker Kafka tests as skipped-unless-configured because the broker could not be run here, and wrote down every shortcut in poc-vs-production.md. I have not run the Docker files. |
| 16 | Address my review comments on the session log pull request (async, pydantic, the session log inside the agent executor with its own config, naming and layout). | Did all of them, merged the change down through the other three pull requests, and replied on each comment. | Accepted; where a comment was open to two readings it said which one it took. |
| 17 | Move the model's context from Temporal's workflow history to the session log (one pull request), then discuss how to handle a very large number of messages before building it (a second). Later: rebase it all onto the refactored session log. | The model activity now reads its context from the log and the workflow carries progress only. It found the log lacked what a context needs (the user's messages, human answers, denied calls, the sandbox note) and added them, found that a result that fails to be logged after a tool ran can no longer be dropped, and that the log's scrubbed copy is now what the model sees. After the refactor of the log (async, typed payloads) it re-ported the change onto it. | Accepted the design; I confirmed the scrubbed-result default and that no sessions are running at deploy. |
| 18 | Build the large-context handling in three pull requests (drop old messages to a token budget; stub large results; summaries), after we agreed the flow. | Phase 1: a budget per model, a token counter interface, and a function that drops the oldest whole steps and says so. It chose to replace a single over-large result by a notice (never cut it) and to fail only when the task itself cannot fit. | Accepted. I chose the order and ruled out cutting results. |
| 19 | Phase 2 of the large-context work: stubbing with a way to read the original back. | Stubs for large, old results (the newest are shown whole), and a `read_result` tool the executor runs itself, from the session log, in pages. It made stubbing opt-in per agent so a stub never promises a way back an agent lacks. | Accepted. |
| 20 | Phase 3 of the large-context work: summaries. | A `summary` entry in the log, written once when the context nears its budget and reused (a retry finds it, so no second summary is paid for), made from the previous summary and the steps since; the task and the newest step are never summarised. It chose a negative log position for it so nothing stored had to be renumbered, and stored it scrubbed. | Accepted. The trigger and keep fractions (80% and 40%) are assumptions to tune with a real model. |
| 21 | Review all four large-context pull requests: code structure, missing data classes, sloppy code and docs. | The context assembly moved out of the activities into `ContextBuilder`; the loose dicts got types (`Message`, `InboxMessage`, a typed log event, `ReadResultArgs`); the SQLite log reads one entry by key; the proposal document, whose phase 3 text sat under "Not proposed now", was rewritten as one design document. Each fix went into the pull request it belongs to, and the later branches merge the earlier ones. | Accepted. |

## Three places I overrode or corrected AI output

1. **Temporal vs. a custom state table for agent-session-manager**
   **What AI said:** It strongly favoured a custom solution built on a state table, with epochs to fence out old executors.
   **What I did instead:** I chose Temporal and built the solution on it.
   **Why:** Temporal gives a faster start, fewer bugs and less maintenance than a custom state-table solution. It was the right trade for the initial build.

2. **High-level design**
   **What AI said:** Its first design proposal was very complex, full of technical jargon and many services.
   **What I did instead:** I spent an hour debating it, then overrode it completely. I wrote my own set of services and models and asked the AI to write the design from those.
   **Why:** The proposal was too complex to build or explain. A simple design I understood was more useful. 

3. **Where the agent loop runs**
   **What AI said:** For a long time it pushed to run the whole agent loop inside the sandbox, because tenants might bring their own loop code someday.
   **What I did instead:** I pushed back. We write the loop, so running it is the platform's job. Only the code tool runs in the sandbox, created when needed.
   **Why:** This also settled the question of a sandbox per tool call versus one for the whole agent. No sandbox sits idle while an agent waits. It was an important call.

## One place AI was clearly better than I would have been alone

**Example: building the scheduler and runtime**

- **What it did:** I asked it to build the scheduler and runtime on Temporal with tests, then to review the PR and fix issues, repeating until satisfied. I also followed its suggestion to refactor the code into a proper structure. It generated the code, fixed several bugs on its own, and added many test cases covering all the scenarios.
- **What I did with it:** Accepted, with a note that the design still needs improving.
- **Why it beat me:** Writing this much code and this many tests myself would have taken far longer, and I would definitely have missed several integration test cases. (ai_log.md rows 67–69)

**Another example: keeping secrets away from the agent (network proxy)**

- **What it did:** I asked for a proposal on how to stop secrets reaching the agent, especially in tool calls. It proposed a network proxy that holds the real credentials. It also pointed out the problem cases: gRPC and raw TCP can't have a credential injected, and HTTPS needs extra handling. It made clear how complex the whole thing is.
- **What I did with it:** I discussed it at length, recorded gRPC and TCP as known limitations, and accepted the proxy proposal.
- **Why it beat me:** I thought this would be easy. I was only thinking of connectors, like adding a Slack or email connector. I hadn't considered that code running in the sandbox can make its own network calls that need secrets too. I didn't know the complexity or the cases behind it. (ai_log.md rows 53–56, 60–62)

## One thing I deliberately did without AI

- **What:** The design and the entity models. I first tried to vibe-code them with AI and it failed badly. I wrote my own design and architecture, then asked the AI to review it.
- **Why:** I wanted the design to be mine. I learnt from the failed attempt that the AI can review a design well but should not be the one to come up with it.
