# minion

A headless, agentic tool-calling runtime in Rust. One small static binary that
runs a *team* of LLM agents over typed Rust tools, triggered from the CLI,
Kafka, HTTP, or a cron schedule. No UI, no TUI, no flow-graph framework.

## Architecture

```
        triggers                     workers (N in one process)
┌────────────────────────┐        ┌──────────────────────────────────┐
│ CLI     one-shot       │        │ lead           role: leader      │
│ Kafka   INPUT_TOPIC    │        │ researcher-1   role: researcher  │
│ REST    POST /execute  │───────▶│ researcher-2   role: researcher  │
│ Cron    schedule       │        │ publisher      role: publisher   │
└────────────────────────┘        └──────────────────────────────────┘

     each worker owns                shared by every worker
┌────────────────────────┐        ┌──────────────────────────────────┐
│ ReactLoop + RunControl │        │ tools: http_request, sql_query,  │
│ model, by name or role │        │   file_access, kafka_publish,    │
│ system prompt          │        │   mcp server__*                  │
│ file sandbox           │        │ team bus: roster, mail, delegate │
│ tool policy            │        │ model catalogue, routed by role  │
│ bounded task queue     │        │ HTTP clients, DB pool, producer  │
└────────────────────────┘        └──────────────────────────────────┘
```

Work is routed to a worker by name, by `role:<role>`, or — with no target —
to the least loaded worker that accepts external tasks.

The decision layer never depends on the transport layer. `ReactLoop` talks to
two traits — `Brain` (a completion provider) and `ToolRegistry` — which is why
the entire agent is unit-testable with no provider, broker, or database.

Expensive things (HTTP clients, database pools, the Kafka producer, MCP child
processes) are built once and shared. Everything that *defines* an agent —
identity, filesystem scope, permitted tools, model, system prompt — is per
worker. That split is what makes eight agents in one container cost roughly
what one costs.

### The loop

```
history := [user prompt]
repeat up to MAX_TURNS:
    checkpoint            -- honour pause/stop, enforce the run deadline
    compact history       -- drop old turns once past the message budget
    content := brain.complete(preamble, history, tool schemas)
    if content has no tool calls -> return its text        (terminal)
    append the assistant turn to history
    run every requested tool concurrently, each under its own timeout
    truncate and append each result as a tool_result message
-> MaxTurnsExceeded
```

Four properties are load-bearing:

- **Tool failure is not run failure.** A tool that errors — or times out — hands
  its error text back to the model as an ordinary tool result. Models routinely
  recover by fixing arguments or changing approach; aborting would throw that
  away.
- **The turn budget is enforced by the runtime, never by the prompt.** A model
  cannot talk its way past `MAX_TURNS`.
- **Nothing in a run grows without a bound.** History, tool output, and the
  transcript all have ceilings, because a per-turn allocation that is never
  reclaimed is a leak whatever the allocator says.
- **Nothing in a run waits forever.** Every turn passes a checkpoint that
  enforces the deadline and honours operator commands; every tool call and every
  completion carries its own timeout.

## Quick start

```bash
cp .env.example .env      # then set MINION_LLM__API_KEY
cargo run -- check        # validate config; prints instance id, models, workers
cargo run -- run --prompt "Summarize the last 10 rows of the orders table"
cargo run -- serve --api  # daemon: REST trigger + health + heartbeat
```

For a multi-agent deployment, copy `minion.example.toml` to `minion.toml` (or
point `MINION_CONFIG` at it). It is a worked example of the whole surface:
models by role, workers with their own scopes and skills, team messaging, and
the memory and timeout bounds.

### Modes

| Command | Behaviour |
|---|---|
| `minion run --prompt "..."` | One shot. Prints the answer, exits 0/1 on success/failure. `--json` for the full transcript, `--worker` to pick an agent. |
| `minion serve --api` | `POST /execute` on `:8080`. |
| `minion serve --kafka` | Consumes `INPUT_TOPIC`, publishes results to `OUTPUT_TOPIC`. |
| `minion serve --cron` | Runs the configured prompt on a schedule. |
| `minion check` | Builds everything without spending a token or binding a port, prints the instance id, the model catalogue, and the workers, then exits. Good preflight. |

Flags are additive with configuration: a flag can enable a trigger, but
omitting it never disables one that config turned on. Several can run at once.

If a trigger cannot start or dies — a port already bound, a broker that will
not take a subscription — `serve` shuts the process down and exits non-zero
rather than staying up and passing health checks while nothing can reach it.

### REST

```bash
curl -s localhost:8080/execute \
  -H 'content-type: application/json' \
  -d '{"prompt":"Sync users","correlation_id":"req-1"}'
```

Returns the run envelope (`ok`, `output`, `turns`, `tool_calls`, `agent_id`,
`worker`, …). HTTP status mirrors `ok`, so ordinary retry/alerting tooling works
without parsing bodies. Pass `"background": true` to get `202 Accepted`
immediately instead — useful when the caller times out faster than the agent
finishes. Background work is queued on a *bounded* worker queue, so a caller
that fires faster than the agents can work gets `503`, not an ever-growing pile
of detached tasks.

Add `"worker": "researcher"` or `"worker": "role:reviewer"` to route to a
specific agent; omitted, the task goes to the least loaded worker that accepts
external work.

### Kafka

Messages may be `{"prompt": "...", "correlation_id": "...", "worker": "..."}` or
plain text, so the agent drops onto an existing topic without rewriting its
producers. The message key is used as the correlation id when the body has none,
and `worker` routes to a named agent or a `role:` — a producer that knows which
specialist it needs does not need a second topic to reach one. Offsets are
committed after the result is published (at-least-once): duplicate work is
recoverable, lost work is not.

## Workers

Declare workers in `minion.toml`. Each gets its own identity, filesystem scope,
skill set, model, system prompt, and turn budget; `replicas` scales a hot role.
Workers with `accepts_external = false` serve only their teammates.

Declaring none runs exactly one worker configured from the top-level settings,
which is why a configuration written before workers existed behaves identically.

```toml
[[workers]]
name = "researcher"
role = "researcher"
replicas = 2
skills = ["search", "summarize"]
model_role = "summary"
file_root = "./workspace/research"   # its own sandbox; siblings cannot read it
deny_tools = ["kafka_publish"]
system_prompt = "You research. You never publish."
# system_prompt_file = "/etc/minion/researcher.md"   # wins over the inline one
```

The isolation is real, not advisory: a worker with its own `file_root` gets its
own sandboxed `file_access`, so it cannot read a sibling's files even by asking
for `../`. Tests assert exactly that.

```console
$ curl -s localhost:8080/workers | jq -r '.workers[] | "\(.name)\t\(.role)\t\(.state)\t\(.model)"'
lead            leader          idle    gpt-5.2
researcher-1    researcher      idle    Qwen/Qwen3-32B
researcher-2    researcher      idle    Qwen/Qwen3-32B
publisher       publisher       idle    gpt-5.2
```

## Controlling a running agent

Each worker services its command channel *while* a run is in flight, so an
operator does not wait twelve turns for a task to finish. Commands take effect
at the run's next turn boundary, where no tool call is half-executed.

```bash
curl -s localhost:8080/workers                       # every worker and its state
curl -s localhost:8080/workers/researcher-1          # one worker in detail
curl -s localhost:8080/workers/researcher-1/control \
  -H 'content-type: application/json' \
  -d '{"action":"pause"}'                            # also: resume, stop, preempt
curl -s localhost:8080/workers/lead/control \
  -H 'content-type: application/json' \
  -d '{"action":"preempt","prompt":"drop everything and check the incident"}'
```

`stop` ends the current task and leaves the worker available; `pause` is a
statement about the worker and survives into the next task until `resume`.

## Teams

With `team.enabled`, every worker joins a roster and gets `team_roster`,
`team_send`, and `team_inbox`; roles permitted to delegate also get
`team_delegate`. Addressing is by name, by `role:<role>`, or `all` — so a leader
is not coupled to how many researchers exist.

Delegation is asynchronous by design: `team_delegate` returns a ticket
immediately and the result arrives in the requester's inbox as mail. A leader
that blocked on a member could be blocked on a member waiting for the leader,
and with a fleet of agents that deadlock is not hypothetical.

The sender identity on a message comes from the tool instance, not from an
argument, so one agent cannot issue instructions in another's name. Who may
delegate is configurable (`team.delegate_roles`) — otherwise any worker can
conscript the whole team, and one prompt injection becomes all of them. A worker
whose role may not delegate is never shown the tool in the first place.

Mailboxes are bounded and drop the oldest message when full, counting the loss
and reporting it on `/status`: an agent that stops reading its mail must not be
able to exhaust the process, and when something has to go, stale coordination
chatter has usually been overtaken by events.

## Tools

Every tool that reaches outside the process carries a guard enforced in Rust,
not requested in the prompt:

| Tool | Guard |
|---|---|
| `http_request` | Optional host allowlist (a leading `.` permits subdomains). `http(s)` only — `file://` is refused. Response body truncated. |
| `sql_query` | Read-only: single statement, must be `SELECT`/`WITH`, comments stripped so `--` cannot hide a second statement, mutating keywords refused. Row-capped. |
| `file_access` | Sandbox root. Absolute paths refused, `..` resolved lexically, resolved paths re-checked after canonicalization so symlinks cannot escape. Writes opt-in, size-capped. |
| `kafka_publish` | Optional topic allowlist. |
| `mcp_client` | Tools discovered at runtime from MCP servers (stdio or streamable HTTP), namespaced `server__tool` and sanitized to the provider's name constraints. |

For `sql_query`, the guard is the second lock — also give the agent a role with
only `SELECT` grants.

### Allow and deny

`tools.denied` is an absolute blacklist and `tools.allowed`, when non-empty, is
an absolute allowlist. Workers may narrow both (`deny_tools`, `allow_tools`) but
never widen them: a worker's allowlist is intersected with the global one and
its denylist is unioned. **Deny always wins** — an allowlist says what a worker
is *for*, a denylist says what must never happen, and if the two disagree the
safety statement is the one that has to hold.

A trailing `*` matches a namespace (`github__*`), which is the only way to
express a rule about MCP tools that are discovered at runtime.

Denied tools are not advertised to the model at all, and calling one anyway is
refused in Rust with a message that tells the model to try another approach.
Note that an allowlist applies to team tools too, so a worker with one must
list `team_*` if it is expected to talk to its teammates.

## Models

Configure as many endpoints as you like, each with its own URL, credential, and
model id, and route work to them by *role* rather than by model name:

```toml
[[models]]
name = "planner"
model = "gpt-5.2"
roles = ["default", "planning"]
description = "Deep reasoning, decomposition, and delegation."
fallback = "local"          # after its own retries are exhausted

[[models]]
name = "local"
model = "Qwen/Qwen3-32B"
base_url = "http://vllm:8000/v1"
roles = ["summary", "fast"]
description = "On-prem summarizer. Cheap, no data egress."
```

Roles are an open set — `planning`, `coding`, `summary`, `fast`, `default`, or
anything a deployment invents. Swapping which model summarizes then touches one
line, not every worker. A worker names a `model` or a `model_role`; an unknown
name or an unserved role fails at boot rather than as a provider 404 hours after
deploy.

Declaring no `[[models]]` presents the legacy `[llm]` pair as a two-model
catalogue, so configurations written before this existed keep working.

## Staying unstuck

The failure this runtime is built against is not an error — errors are reported
to the model, which routinely recovers. It is an agent that is *stuck*: a socket
that never closes, a tool that never returns, a run that stopped making progress
an hour ago while every health check says the process is fine.

So every wait has a bound, layered so that the cheapest recovery is tried first:

| Layer | What it catches |
|---|---|
| Completion timeout | A provider that accepts the connection and never answers. |
| Retry with capped backoff | Rate limits, 5xx, dropped sockets — *only* failures that could plausibly succeed next time. A 401 is never retried. |
| Circuit breaker | An endpoint that is down: calls are refused immediately instead of each paying a full timeout. Shared per endpoint, so models behind one gateway learn the outage once. |
| Model fallback | A model that is failing while another can do the work. |
| Tool timeout | A tool that hangs. The timeout is reported to the model as an ordinary tool failure, so it can narrow the request or route around it. |
| Run deadline | An agent that keeps making progress toward nothing. Tool calls are clamped so one cannot overrun the run's budget. |
| Stall watchdog | A run stuck somewhere no deadline reaches. The worker drops the run future outright — cancellation is the only recovery that works here — and reports a stalled outcome to whoever was waiting. |

## Memory

The process is expected to run for weeks, so anything that grows per turn,
per call, or per request has a ceiling:

- **History** is compacted mid-run to `max_history_messages`, always keeping the
  original task and never leaving a tool result whose originating call was
  dropped (the provider would reject it).
- **Tool results** are truncated to `max_tool_result_bytes` with a note saying
  what was withheld, so the model can narrow its request rather than reason from
  a silent fragment.
- **Transcripts** keep the most recent `max_transcript_calls` and report how
  many they dropped.
- **Queues** are bounded per worker; a full queue is refused with a retryable
  error rather than buffered.
- **Concurrency** is capped process-wide by `max_concurrent_runs`, because peak
  memory is set by how many conversation histories exist at once.
- **Worker threads** default to one per core *capped at four*, so a container
  with a one-core quota on a large host does not allocate dozens of stacks.

## Observability

Every process generates an instance id at startup (`minion-k3x9a2m4b7q1`, or
whatever `instance_id` pins it to) and every worker derives its own from it
(`minion-k3x9a2m4b7q1.researcher-1`). The id appears on health payloads, on
heartbeats, and on every result envelope, so a result from a fleet of agents
sharing one topic can always be traced to exactly one agent.

- `GET /healthz` — liveness. 200 as soon as the process is up, *including*
  during startup, so a slow boot is not restart-looped.
- `GET /readyz` — readiness. 503 until wiring completes, and 503 again the
  moment shutdown begins. That combination is what drains traffic without
  triggering a restart.
- `GET /status` (health port) — the page to open when a probe goes red:
  instance id, every worker's state and counters, the model catalogue, the team
  roster with mailbox depths, and the active limits.
- Heartbeat every `HEARTBEAT_SECS` to `tracing`, and optionally to a Kafka
  monitor topic so liveness is visible from the data plane. It carries the
  instance id and per-worker state, so a fleet is observable without scraping
  each instance's HTTP port.
- Structured JSON logs by default (`JSON_LOGS=false` for human-readable).
- **The debug console** (below): a live, rolling view of what the agent is
  thinking, sending, and calling — the part logs do not give you.
- SIGINT/SIGTERM: fail readiness → cancel triggers → workers finish their
  current run (or end it at the next turn boundary and still answer the caller)
  → drain within the grace period → flush the Kafka producer. A subsystem that
  fails on its own takes the same path and exits non-zero.

### The debug console

Logs tell you a run happened. The console tells you *what the agent did*: open
`http://localhost:8080/console` while the API trigger is running and watch, as
it happens —

- the prompt a run started from, and the model and turn budget it got;
- each turn, with how much conversation is in context;
- **what was sent to the model** — system preamble and the full message list,
  exactly as it goes on the wire;
- **what came back** — the completion text, or the tool calls it asked for;
- **each tool call with its arguments**, and **each result** (or the error text
  the failure handed back to the model), with per-call timings;
- how the run ended: the final answer, or the error, with turns consumed.

It renders as an auto-scrolling terminal: click any line to expand its payload,
filter by kind, worker, or text, and pause or follow at will. Scrolling up stops
the follow; scrolling back to the bottom resumes it. There is also a prompt box
that submits a background run, so a console is enough to drive an agent and
watch it work.

```text
02:32:58.659 minion    RUN    run started on gpt-5.2 (budget 50 turns, 2 tools)
02:32:58.660 minion t1 TURN   turn 1/50 -- 1 messages in context
02:32:58.660 minion t1 ->LLM  -> gpt-5.2: 1 messages
02:32:58.665 minion t1 LLM->  <- completion: 1 tool call(s): file_access
02:32:58.665 minion t1 TOOL   calling `file_access`
02:32:58.667 minion t1 RESULT `file_access` returned ok in 1ms
02:32:58.675 minion t2 LLM->  <- completion: final answer
02:32:58.675 minion t2 DONE   run completed after 2 turn(s) in 15ms
```

Three endpoints, all on the API port:

- `GET /console` — the page itself, embedded in the binary (no asset mount, no
  CDN, nothing external to fetch: it works in an air-gapped container).
- `GET /console/events?since=<seq>` — the live stream, Server-Sent Events. The
  retained backlog first, then live events, de-duplicated by sequence number so
  a reconnect resumes without reprinting.
- `GET /console/log?since=<seq>` — the same events as JSON, for `curl` in a
  pipeline or anything that cannot hold a stream open.

Bounded and lossy on purpose: `trace_buffer` events are retained (500 by
default), each payload is clipped, and a console that cannot keep up drops
events rather than slowing the agent — it says so in-band when it does.

Because the stream carries prompts and tool output verbatim, it is as sensitive
as the run itself. Set `observability.console_enabled = false` (or
`MINION_OBSERVABILITY__CONSOLE_ENABLED=false`) wherever the API port is reachable
by anything untrusted; the endpoints then 404 and the runtime publishes nothing.

## Configuration

Layered, later wins: defaults → `minion.toml` → `MINION_*` env vars, where `__`
denotes nesting (`MINION_LLM__MAX_TURNS` → `llm.max_turns`). `MINION_CONFIG`
points at the TOML file when it is not next to the binary. `OPENAI_API_KEY`
and `DATABASE_URL` are honoured as aliases. See `.env.example` for the flat
surface and `minion.example.toml` for the structured one (models, workers,
team) — a test asserts that example parses and validates, so it cannot drift.

Any OpenAI-compatible endpoint works by setting `BASE_URL` — DeepSeek, vLLM,
Ollama, Groq, Together. With no `[[models]]` block, `FAST_MODEL` is the
automatic fallback when the primary model errors; with one, each entry declares
its own `fallback` (see [Models](#models)).

Per-worker settings — prompt, sandbox, skills, model, turn budget — live only in
the TOML layer, since they are a list rather than a flat key.

| Section | What it decides |
|---|---|
| `[llm]` | Defaults every model inherits, and the whole catalogue when no `[[models]]` are declared. |
| `[[models]]` | Named endpoints: URL, credential, model id, roles, fallback. |
| `[[workers]]` | The agents to run: identity, role, replicas, prompt, sandbox, skills, tool policy, model. |
| `[team]` | Roster, mailbox bounds, and which roles may delegate. |
| `[runtime]` | Thread and concurrency sizing, and the memory ceilings. |
| `[resilience]` | Every timeout, the retry budget, the breaker, the stall watchdog. |
| `[tools]` | Tool guard rails, the global allow/deny lists, and MCP servers. |
| `[server]` `[kafka]` `[cron]` | Triggers, all opt-in. |
| `[observability]` | Log filter and format, heartbeat period, shutdown grace. |

## Tests

```bash
cargo test      # 318 unit tests, no network, no broker, no database
cargo clippy --all-targets
```

The suite covers the loop's control flow against a scripted brain (tool
dispatch, parallel calls, turn-budget enforcement, hallucinated tools, provider
failure), every tool guard, the axum routers via `oneshot`, Kafka payload
handling, cron expression normalization, and the heartbeat on a paused clock.
`sql_query` is exercised against a real in-memory SQLite database.

The behaviour added for teams and resilience is tested the same way, without a
provider: history compaction and output caps, tool and run deadlines, pause /
stop / preempt against a run held mid-tool, the stall watchdog on a paused
clock, circuit-breaker state transitions, mailbox overflow, delegation and its
reply-as-mail contract, and a full multi-worker `AppState` asserting that one
worker cannot read another's sandbox or call a globally denied tool.

## Container

```bash
docker build -t minion:latest .
docker run --rm --env-file .env -p 8080:8080 -p 9090:9090 minion:latest serve --api

# A configured team: mount the TOML and point MINION_CONFIG at it.
docker run --rm --env-file .env \
  -v "$PWD/minion.toml:/etc/minion/minion.toml:ro" \
  -e MINION_CONFIG=/etc/minion/minion.toml \
  -p 8080:8080 -p 9090:9090 minion:latest serve --api
```

Multi-stage with `cargo-chef` dependency caching, producing a statically linked
musl binary on `scratch` — no shell, no package manager, no libc, running as
uid 65534.

Measured image content, with the multi-agent runtime included: **12.2 MiB
uncompressed** (a 12.0 MiB binary plus the CA bundle), **5.5 MiB compressed** —
what a `docker pull` actually transfers.

Docker will quote three different numbers for this image, and only one of them
is the filesystem:

```bash
docker images minion:latest                              # 18.8MB  -- includes attestation manifests
docker image inspect minion:latest --format '{{.Size}}'  # 6.0 MB  -- compressed layer size, not content
docker create --name m minion:latest && docker export m | wc -c   # 12.8 MB -- the actual filesystem
```

The exported filesystem is the one to trust; the other two answer different
questions and are easy to misread as the image being larger or smaller than it
is. (Older Docker versions reported `.Size` as uncompressed content, so this
advice depends on the version — measure, do not assume.)

The build verifies static linkage by asserting the ELF has no `NEEDED` entries.
It deliberately does not use `ldd`: Rust's musl target emits a *static-pie*
binary, and busybox `ldd` prints the musl loader for those even though they are
fully self-contained.
