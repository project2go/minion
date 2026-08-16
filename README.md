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
│ file sandbox           │        │ skill library, loaded per task   │
│ tool policy + skills   │        │ team bus: roster, mail, delegate │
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
identity, filesystem scope, permitted tools, skill scope, model, system prompt —
is per worker. That split is what makes eight agents in one container cost roughly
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
models by role, workers with their own scopes and skill sets, the skill library,
team messaging, and the memory and timeout bounds.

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

The broker is **external by design**. `MINION_KAFKA__BROKERS` is an ordinary
`bootstrap.servers` string and nothing ties it to the bundled `docker-compose.yml`
— point it at the bus you already run. See
[Running without the bundled stack](#running-without-the-bundled-stack), which also
covers the one thing that does not work yet: TLS/SASL.

## Workers

Declare workers in `minion.toml`. Each gets its own identity, filesystem scope,
tool policy, [skill scope](#skills), model, system prompt, and turn budget;
`replicas` scales a hot role.
Workers with `accepts_external = false` serve only their teammates.

Declaring none runs exactly one worker configured from the top-level settings,
which is why a configuration written before workers existed behaves identically.

```toml
[[workers]]
name = "researcher"
role = "researcher"
replicas = 2
skills = ["incident-triage", "data-report"]   # its skill scope; omit for all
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

## Skills

A skill is a markdown file with frontmatter — the same shape the Claude Code CLI
uses — holding a procedure: how this operator wants a class of work thought
about, which tool to reach for first, what to refuse.

```markdown
---
name: incident-triage
description: Use when an alert fires and the cause is not yet known.
allowed-tools: http_request, sql_query
---

1. Establish the symptom before the cause: what, since when, for whom, how often.
2. Prefer the boring explanation — a deploy, a credential, a full disk.
3. One change at a time, then re-measure.
4. Every claim in the writeup names the evidence it rests on.
```

Drop it in `./skills` as `<name>.md` or `<name>/SKILL.md` and it is available.
Two worked examples ship in [`skills/`](skills).

**Selection happens at run time, by the model.** Only the catalogue — each
skill's name and its one-line "use when" — goes into the system prompt. The
instructions arrive when the model calls the `skill` tool with the names it
judges relevant, which is what makes a library of thirty skills affordable: an
unused skill costs one line of context rather than a page.

**They combine.** A task that is half incident and half report loads both in one
call and follows both — hence a list of names rather than one.

**They rank above defaults, below the runtime.** A loaded skill outranks the
model's own habits and the general system prompt for the work it covers,
including which tool to reach for. It cannot widen anything: tool policy, the
filesystem sandbox, and the turn budget are enforced in Rust, outside the
conversation. `allowed-tools` in the frontmatter is a hint about which tools the
procedure expects — never a grant.

Scope a worker with `skills = ["incident-triage"]`; omit it and the worker draws
on the whole library. What a worker cannot load, it cannot be talked into
following, and the resolved names are what the team roster advertises, so the
advertisement and the capability cannot drift. `deny_tools = ["skill"]` removes
the mechanism from a worker entirely.

```toml
[skills]
enabled = true
dirs = ["./skills", "/etc/minion/skills"]   # first to define a name wins
max_skill_bytes = 32768                     # a loaded skill is re-sent every turn
slash_commands = true                       # `/incident-triage` invokes one by name
```

A malformed skill file is logged and skipped rather than fatal: an agent with
nine good procedures and one typo starts with nine, loudly.

### Invoking one by name

Selection by the model is right when the operator is exploring and wrong at 3am,
when they already know which runbook applies and want to know it was followed.
So a prompt can name the procedure the way it would in the Claude Code CLI:

```console
$ minion run --prompt "/incident-triage checkout is 500ing since the 14:20 deploy"
```

The command is resolved in Rust, before the first completion. The procedure is
inlined into the task itself, so turn one already has it — no completion spent
deciding, no tool round-trip spent loading, and no chance the model reads the
description and decides the runbook was optional:

```text
The operator invoked `/incident-triage` for this task. The procedure below is in
force from here on: follow it as written, in preference to your own defaults [...]

## Skill: `/incident-triage`

1. Establish the symptom before the cause [...]

## Task

checkout is 500ing since the 14:20 deploy
```

It works from every trigger — the CLI, `POST /execute`, a Kafka task, a cron
task, and one worker delegating to another — because every prompt in the system
goes through the same loop. `AgentRun` and the result envelope carry `invoked_skills`,
so a consumer can see which procedure produced a writeup.

**What counts as a command.** Prompts are prose, and prose is full of slashes
that are not commands. A `/word` is a command only when the slash starts the
prompt or follows whitespace, the word is a skill slug, and what follows it is
whitespace, the end, or sentence punctuation. So `/var/log/app.log`,
`https://host/data-report`, `and/or`, and a backticked `` `/incident-triage` ``
in a question *about* the command are all left alone, and a prompt containing no
command is passed through byte for byte.

**Combining and arguments.** `/data-report then /incident-triage on the result`
inlines both, in the order typed, once each. Text after a leading command is the
task, and also fills `$ARGUMENTS` and `$1`..`$9` if the skill body uses them; a
placeholder with nothing to fill it reads `(none given)` rather than vanishing.

**A command grants nothing.** It resolves against *that worker's* skill scope, so
`/publish` on a researcher scoped to `["search"]` is an unknown command — the run
continues, the task is carried out, and the model is told which commands exist:

```text
Note: `/publish` is not a skill on this agent. Available: `/search`, `/summarize`.
Carry out the task as written, and say which command was meant if it matters.
```

A worker with `deny_tools = ["skill"]` has no commands at all, for the same
reason it has no catalogue. And an invoked skill is exactly as binding, and
exactly as powerless, as a loaded one: policy, sandbox, and turn budget are
enforced outside the conversation. Set `slash_commands = false` where prompts
arrive from a source in which a leading slash is ordinary text; the `skill` tool
is untouched by the switch.

#### One, end to end

Against a running agent, with no instruction beyond the command itself:

```console
$ curl -s -X POST localhost:8080/execute -H 'content-type: application/json' -d '{
    "prompt": "/incident-triage The checkout API started returning HTTP 500 on about
               12% of requests at 14:20 today. A deploy of checkout v4.11 went out at 14:18.",
    "correlation_id": "slash-smoke-1"
  }' | jq '{ok, turns, invoked_skills, tools: [.tool_calls[].tool]}'

{
  "ok": true,
  "turns": 2,
  "invoked_skills": ["incident-triage"],
  "tools": ["file_access"]
}
```

The answer came back in the runbook's four sections — Impact, Cause, Confidence,
Next action — with a confidence level and one named next step, because
[`skills/incident-triage/SKILL.md`](skills/incident-triage/SKILL.md) says to and
nothing in the prompt did. There is no `skill` call in the transcript: the
procedure was already there on turn one.

The `file_access` call is the same point from the other side. The prompt said
*do not call any tools*; the runbook says to keep the evidence in a file, and the
runbook won, which is the documented precedence working. The call then failed —
`writes are disabled (set tools.file_write_enabled=true)` — the error went back
to the model as an ordinary tool result, and the run finished anyway. A skill
that names a tool in `allowed-tools` still gets nothing the runtime withheld.

### What reaches the model, and what it costs

Only the catalogue is in the prompt; a body reaches the provider on the turn
after the model loaded it, and never otherwise. The two skills shipped here are
3,011 bytes of instructions and cost **1,427 bytes of prompt**, most of which is
the fixed protocol paragraph — each additional skill adds roughly its
description, about 125 bytes. A test drives a whole run and asserts over every
byte that crossed the `Brain` boundary: an unloaded skill's instructions appear
in no preamble, no history, and no tool schema, on any turn.

```text
  the model chooses                        the operator chose
  ─────────────────                        ──────────────────
t1  preamble: catalogue        ← 1.4 KB    preamble: catalogue        ← 1.4 KB
    history:  the task                     history:  the task, with the
    model  →  skill(["incident-triage"])             procedure already in it
                                           model  →  works the documented way
t2  preamble: unchanged
    history:  + that skill's instructions
    model  →  works the documented way

  two completions, one round-trip          one completion
```

A named command trades the catalogue's cheapness for certainty: the body is in
turn one whether or not the model would have picked it, which is the right trade
exactly when the operator already knows and the wrong one when they are
exploring. Both paths cost the same prompt; only the timing differs.

### When to write one

| Write a skill when | Example |
|---|---|
| A kind of work has a *procedure* — an order of operations, a thing to check first | `incident-triage`: symptom before cause, boring explanations first |
| The house has a standard for an output | `data-report`: every figure carries its window, its denominator, and the query behind it |
| Which tool to reach for is not obvious from the tool descriptions | "pull metrics with `http_request` before querying the warehouse" |
| Something must be refused or escalated | "never publish without a named reviewer" |
| The rule applies to *some* tasks, not all of them | anything that would otherwise bloat every system prompt for a case that comes up twice a week |

Keep it out of a skill when: it applies to *every* task (that is the system
prompt), it is a capability question (that is `allow_tools`/`deny_tools` — a
skill cannot grant anything), or it is a one-off instruction (put it in the
prompt you send).

Descriptions decide everything, because they are all the model has when
choosing. Write **when to use it**, not what it is about: "Use when an alert
fires and the cause is not yet known" selects correctly; "About incidents" does
not. Keep bodies tight — a loaded skill is re-sent every turn of the run.

### Watching them in use

A load is a deliberate, rare event, so it is logged at `info` with the worker
that did it and what it cost in context. An unknown name — a hallucinated skill,
or one deleted while a prompt still names it — is a `warn` that lists what does
exist.

```json
{"level":"INFO","fields":{"message":"skills loaded","worker":"researcher-1",
 "skills":"[\"incident-triage\", \"data-report\"]","count":2,"bytes":3011,
 "available":2},"target":"minion::skills::tool"}
{"level":"INFO","fields":{"message":"skills invoked by name from the prompt",
 "skills":"[\"incident-triage\"]"},"target":"minion::llm::loop"}
{"level":"WARN","fields":{"message":"skills requested that do not exist",
 "worker":"researcher-1","unknown":"[\"postmortem\"]",
 "available":"[\"data-report\", \"incident-triage\"]"},"target":"minion::skills::tool"}
```

That is the record of which procedures actually earn their place in the library,
and the first thing to read when an agent behaved unlike its documented process.
An invocation is logged before the first completion, so a run that followed a
named runbook says so in its first line rather than in a tool call twenty
seconds later.
Alongside it:

- `minion check` prints each worker's resolved skill scope, as `/name` when
  commands are on — the preflight answer to both "was my skills directory found
  at all" and "what can I type".
- `GET /workers` and `/status` carry each worker's skills, so the roster and the
  live process agree; a run's result envelope carries `invoked_skills`, so a
  consumer knows which procedure produced the answer it is reading.
- The [debug console](#the-debug-console) shows the `skill` call and the
  instructions that came back, in the turn where they landed.

```console
$ curl -s localhost:8080/workers | jq -r '.workers[] | "\(.name)\t\(.skills | join(","))"'
lead            data-report,incident-triage
researcher-1    incident-triage
publisher       data-report
```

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
- Skill loads are logged with the worker, the names, and the context they cost
  — the record of which procedures an agent actually follows. See
  [Skills](#watching-them-in-use).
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

Per-worker settings — prompt, sandbox, skill scope, model, turn budget — live
only in the TOML layer, since they are a list rather than a flat key.

| Section | What it decides |
|---|---|
| `[llm]` | Defaults every model inherits, and the whole catalogue when no `[[models]]` are declared. |
| `[[models]]` | Named endpoints: URL, credential, model id, roles, fallback. |
| `[[workers]]` | The agents to run: identity, role, replicas, prompt, sandbox, skills, tool policy, model. |
| `[skills]` | Where the skill library lives, and its size ceiling. |
| `[team]` | Roster, mailbox bounds, and which roles may delegate. |
| `[runtime]` | Thread and concurrency sizing, and the memory ceilings. |
| `[resilience]` | Every timeout, the retry budget, the breaker, the stall watchdog. |
| `[tools]` | Tool guard rails, the global allow/deny lists, and MCP servers. |
| `[server]` `[kafka]` `[cron]` | Triggers, all opt-in. |
| `[observability]` | Log filter and format, heartbeat period, shutdown grace. |

## Tests

```bash
cargo test                     # 437 tests, no network, no broker, no database
cargo test --features kafka    # 456 -- the Kafka connector brings its own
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

### Tests that measure rather than assert

Types were well covered; *cost* was not, and none of the tests above would have
failed if any of the performance work regressed. Five harnesses close that:

```bash
cargo bench                                                   # divan; CPU per turn, per run
cargo build --release
cargo test --release --test footprint -- --ignored --test-threads=1   # RSS, startup, binary
cargo test --release --test load     -- --ignored --test-threads=1    # CPU/run, throughput
cargo test --test deployment                                  # the compose file and docs, as artifacts
cargo test --test tls -- --ignored                            # a real TLS handshake
```

- **`benches/agent.rs`** drives the real `ReactLoop` through a scripted brain: CPU per run,
  per-turn cost as the history grows, trace publishing with and without a subscriber,
  registry dispatch, compaction.
- **`tests/footprint.rs`** spawns the release binary and reads `/proc`: idle `RssAnon`, the
  cost of a replica, thread stack sizes read from `/proc/<pid>/maps`, startup latency,
  `open()` count, `.text` size. `#[ignore]`d because a debug build measures nothing useful.
- **`tests/load.rs`** is the only one that drives the *real* provider adapter, against a fake
  OpenAI-compatible server: CPU per run, and whether throughput actually rises when the
  concurrency is turned up.
- **`tests/deployment.rs`** treats the manifests as artifacts under test — that `docker
  compose up` starts one container, that the limit matches the documented budget, that one
  port is published, that the image does not let mimalloc commit its arenas eagerly. The
  budget and the manifest cannot drift apart without a red test.
- **`tests/tls.rs`** completes an actual handshake. The TLS backend is chosen at compile
  time and installed at runtime, so a missing provider is an error no unit test can see.

Each threshold carries its measured baseline in a comment, so a future reader can see both
the limit and where it came from.

**The harness measures itself first.** A perf fixture that is quietly the bottleneck produces
a flattering number and no error, and this one caught three of its own bugs before any of them
became a conclusion: a scripted brain that deep-cloned *and retained* the whole history every
turn (reading +482% growth where the truth was +34%); a fake provider whose per-conversation
counter survived between measurements; and that same counter keyed on `messages[0]` — which is
the system preamble, identical across runs, so every concurrent conversation shared one counter
and the agent appeared four times faster than it was.
`FakeProvider::assert_faster_than` exists because the original analysis was misled by exactly
this once, and it failed the test each time until the fixture was right.

## Footprint and cold start

Measured on Linux 6.8, four cores, on an otherwise idle host. Two modes, because
they answer different questions: a long-running agent process supervised by systemd, and the
same code as a container. Every number here is reproducible with
[`scripts/measure-footprint.sh`](scripts/measure-footprint.sh), and the budgets are enforced
as tests in [`tests/footprint.rs`](tests/footprint.rs).

### Memory

| | Long-running process | Container |
|---|---|---|
| build | host target, default features | static musl + mimalloc, `--features kafka` |
| **`RssAnon`** — *what a second instance actually costs* | **1.5 MB** | **2.3 MB** |
| `RssFile` — binary text, shared across instances | 8.5 MB | 7.7 MB |
| `VmRSS` — the two added together | 9.9 MB | 9.9 MB |
| what the scheduler sees (`docker stats`) | — | **2.7 MB** |
| threads | 4 | 5 |
| configured limit | — | 128 MB |

**`RssAnon` is the number that matters**, and it is the one most easily misread. `VmRSS`
includes the binary's text pages, which are file-backed page cache — the kernel loads them
once per *node* and shares them across every container running the same image. Counting them
per instance overstates the cost of the hundredth instance by about six times. `docker stats`
reports something different again (the cgroup's `memory.current` minus inactive file pages),
which is why it reads 2.9 MB where the process shows 10.4 MB. Neither is wrong; they answer
different questions.

**Worker replicas are close to free at idle.** Going from 1 to 8 replicas moves `RssAnon` by
under 20 kB, because tools, skills and MCP sessions are shared by `Arc` and only the mailbox,
policy view, preamble and roster entry are per-replica. Memory scales with *in-flight runs* —
each holds a conversation history — which is what `max_concurrent_runs` bounds. And they are
worth having: eight replicas measured **1.9× the throughput** of one against the same offered
load, because a worker executes one task at a time and the concurrency semaphore can only
reduce concurrency, never create it.

**The debug console is free when nobody is watching.** It defaults to on, and used to cost
**15% of every run's CPU and 3.6 MB of RSS** — the loop serialized the whole conversation to
pretty JSON every turn, and the bus clipped it to 8 KB and threw the rest away. Payloads are
now built only when a subscriber exists. Measured across twenty 9-turn runs: **64.0 ms per run
with the console on, 64.0 ms with it off**, and 36 kB of anonymous memory between them.

The container carries ~1 MB more anonymous memory than the bare process. That is mimalloc,
which replaces musl's `mallocng` because `mallocng` costs roughly **1.8× the CPU per run** on
this workload. Left at its defaults mimalloc costs far more than 1 MB: it eagerly commits its
arenas, which measured **9.4 MB of `RssAnon` at idle**. The image therefore sets
`MIMALLOC_ARENA_EAGER_COMMIT=0`, which keeps the allocator's throughput and gives back 7 MB
per instance. Anonymous memory is what bounds density, so an allocator that costs 7 MB to
save CPU is not a trade worth making silently.

### Cold start

| | Long-running process | Container |
|---|---|---|
| **process init → `minion ready`** | **0.6 ms** | **0.9–5.2 ms** |
| → serving requests (API bound) | 2.1 ms | 1.5–6.0 ms |
| `minion check`, whole process lifetime | **41–55 ms** (median 43) | — |
| `docker run … check`, wall clock | — | 820–1250 ms (median ~1150) |

Two things worth reading carefully.

**The in-process figure went from 18 ms to under 1 ms**, and almost all of it came from one
place. 14–17 ms of the old 18 ms elapsed between "tool registry assembled" and "model
catalogue assembled" — that was TLS setup, repeated once per configured model, because each
`reqwest::Client` builds its own rustls config and parses its own copy of the root
certificate store. A `minion check` performed 750 `open` syscalls, 738 of them under
`/etc/ssl/certs`: the trust store walked about three times by a process whose entire job was
to validate configuration and exit. One shared client, injected everywhere, took that step to
**0.07 ms**. Dropping the second crypto backend helped the rest.

**The container figure is not the application.** ~1.1 s for `docker run … check` is dominated
by container create and start; the process inside it is ready in under two milliseconds, and
that number is essentially unchanged from before this work. If cold start matters to you —
scale-to-zero, burst autoscaling — the lever is the container runtime, not minion. The
process is already faster than the thing that launches it.

### The binary

| | Long-running process | Container |
|---|---|---|
| binary | 15.7 MB | 26.1 MB |
| `.text` | **10.6 MB** | 16.8 MB |
| image filesystem | — | 26.3 MB |
| image layers (what `docker pull` transfers) | — | **10.6 MB** |
| build, cold | ~9 min | ~55 min (librdkafka + vendored OpenSSL) |

The release profile uses `opt-level = 3` rather than `"z"`, which is worth **~30% of the CPU
per run** and costs binary bytes — a good trade here, because `.text` is file-backed and
shared per node while the CPU saving is per run and per instance. Despite that, the host
binary's `.text` is *smaller* than before: unifying on one crypto backend removed `aws-lc-rs`
from the graph, and Kafka being an opt-in feature removes librdkafka from a default build.
The container is larger because it ships the Kafka connector with a vendored OpenSSL, and
because the symbol table is deliberately kept — a fully stripped binary cannot be profiled
with `perf`, which is why the CPU figures in the analysis are whole-process rather than
attributed to a function.

### The whole deployment

The process was never the problem. Measured on this host before the work, with every
container idle:

| Container | Memory | Share of stack |
|---|---|---|
| `minion` | 3.5 MB | 0.4% |
| `postgres` | 17.6 MB | 2.1% |
| `kafka` | **787 MB** | **97.5%** |
| **total** | **809 MB** | |

After: **2.7 MB in one container.** Both other services moved to opt-in overlays. On a 4 GB
node that is roughly four deployments before, and a number bounded by something other than
memory now — the per-container Docker overhead (an ~11.9 MB `containerd-shim` and a ~4.2 MB
`docker-proxy` per published port) is several times the agent it supervises. Density is
decided by what is co-located with minion, not by minion.

## Running without a broker or a database

`docker compose up` starts **one container, holding one process**. It used to start three,
and the two that left were 97% of the deployment. `docker stats` on the old idle stack:

| Container | Memory | Share |
|---|---|---|
| `minion` | **3.5 MB** | 0.4% |
| `postgres` | 17.6 MB | 2.1% |
| `kafka` | **787 MB** | **97.5%** |

That was not Kafka being greedy. The `apache/kafka` image launches the JVM with
`-Xmx1G -Xms1G`, and `-Xms` equal to `-Xmx` commits the full gigabyte at startup and never
returns it — so the broker's memory was independent of whether a single message was ever
produced. If you already have a Kafka bus, running a second one to talk to the first was the
most expensive thing in the system.

Both services are now opt-in overlays:

```bash
docker compose up                                                    # just the agent
docker compose -f docker-compose.yml -f docker-compose.broker.yml up   # + a local broker
docker compose -f docker-compose.yml -f docker-compose.postgres.yml up # + a local database
```

The broker overlay caps the heap at `-Xmx512m -Xms128m`, so even the throwaway path does not
repeat the mistake.

**Kafka is a capability, not plumbing.** Nothing inside minion runs on Kafka. Work is queued
on a bounded in-process channel per worker and bounded globally by a semaphore; cron calls
the runtime directly; team delegation and mailboxes are in-memory. Kafka is one of four
triggers, plus an optional result sink and an agent-callable `kafka_publish` tool — all at
the process boundary.

That is now true of the build as well as of the control flow. The connector lives behind a
cargo feature that is **off by default**:

```bash
cargo build --release                    # no librdkafka in the binary at all
cargo build --release --features kafka   # the connector, with TLS + SCRAM + OAUTHBEARER
cargo build --release --features kafka-gssapi  # + Kerberos (needs system cyrus-sasl)
```

`serve --kafka` on a binary built without the feature **exits non-zero and names the
feature**, rather than starting a process that believes it is consuming a topic. Shared
configuration stays portable: `[kafka]` parses on every build, and a binary that cannot
honour `enabled = true` warns once at startup.

### Pointing at an external bus

`MINION_KAFKA__BROKERS` is an ordinary `bootstrap.servers` string, and `[kafka.extra]` passes
arbitrary librdkafka properties through verbatim — which is where credentials for a managed
broker go:

```toml
[kafka]
enabled = true
brokers = "pkc-abc123.eu-west-1.aws.confluent.cloud:9092"

[kafka.extra]
"security.protocol" = "SASL_SSL"
"sasl.mechanisms"   = "SCRAM-SHA-512"
"sasl.username"     = "minion"
"sasl.password"     = "..."
```

`--features kafka` compiles librdkafka with a vendored OpenSSL and SCRAM/OAUTHBEARER, so
this reaches MSK, Confluent Cloud, Redpanda Cloud and Aiven. Only Kerberos needs the extra
`kafka-gssapi` feature. Property values whose keys look like credentials are redacted from
every rendering of the config — `Debug`, `Serialize` and `minion check` — so a future config
dump cannot become a credential disclosure. The keys survive, because "is `sasl.password` set
at all" is the first question a broker refusal raises.

`kafka.enabled = true` with an empty `brokers` **fails `minion check`** rather than quietly
connecting to nothing.

### Where results go without a broker

Every run produces an envelope, and three paths emit one: the Kafka trigger, the cron
trigger, and the heartbeat. `observability.sink` decides where it lands:

| `sink` | Behaviour |
|---|---|
| `stdout` *(default)* | one JSON line per envelope, on stdout — the orchestrator's log pipeline already collects it |
| `kafka` | `kafka.output_topic`; needs `--features kafka` and a configured bus |
| `none` | discarded, as a stated choice |

The default matters: a **cron-only deployment with no broker is still observable from the
data plane**, which it previously was not — the result was logged as prose and dropped. The
REST trigger was never affected; it returns the envelope in the response.


### No Docker at all

The binary is self-contained: one static executable, no runtime, no sidecars.

```bash
cargo build --release
cp .env.example .env          # set MINION_LLM__API_KEY
./target/release/minion check # preflight: config, models, workers -- no ports, no tokens

# one shot
./target/release/minion run --prompt "Summarize yesterday's failed orders"

# daemon: REST trigger on :8080, health on :9090
./target/release/minion serve --api
```

That is the whole install. `serve --api` with no broker and no database is a supported
configuration — `sql_query` simply is not registered when `MINION_TOOLS__DATABASE_URL` is
empty, and the Kafka trigger stays down unless you enable it.

A minimal `.env` for this mode:

```bash
MINION_LLM__API_KEY=sk-...
MINION_LLM__BASE_URL=https://api.openai.com/v1
MINION_LLM__PRIMARY_MODEL=gpt-5.2
MINION_SERVER__ENABLED=true
MINION_KAFKA__ENABLED=false
MINION_CRON__ENABLED=false
MINION_TOOLS__DATABASE_URL=
MINION_OBSERVABILITY__SINK=stdout
```

Run it under systemd, or as a bare process behind whatever supervisor you already use.

### One container, nothing else

Same thing, containerised, with no compose file involved:

```bash
docker build -t minion:latest .
docker run --rm --env-file .env -p 8080:8080 minion:latest serve --api
```

Publish `9090` as well only if something actually scrapes health — each published port costs
a `docker-proxy` process (~4.2 MB), which is more than the container it fronts.

### Against a Kafka bus you already run

When you *do* want the topic listener, point it at the broker you already run and skip the
bundled one entirely:

```bash
docker run --rm --env-file .env \
  -e MINION_KAFKA__ENABLED=true \
  -e MINION_KAFKA__BROKERS=kafka-1.internal:9092,kafka-2.internal:9092 \
  -e MINION_KAFKA__INPUT_TOPIC=agent.input \
  -e MINION_KAFKA__OUTPUT_TOPIC=agent.output \
  -e MINION_KAFKA__GROUP_ID=minion-prod \
  minion:latest serve --api --kafka
```

The consumer's memory bounds are now defaults in code, and this was worth **77 MB**.
librdkafka reserves 64 MB *per partition* for its fetch queue and pre-buffers 100,000
messages, which is where an idle 9 MB process turned into an 88 MB one the moment it met a
real backlog. The mismatch is structural: minion drains at LLM speed — a message is an agent
run — while librdkafka fetches at broker speed, so the queue is always full.

| Same binary, same 60,000-message backlog | RSS |
|---|---|
| librdkafka defaults | 87.7 MB |
| with the density properties | **11.0 MB** |

You no longer have to set them. Any `[kafka.extra]` key is still passed to librdkafka
verbatim and is applied *after* the defaults, so a genuinely fast-draining consumer can buy
the buffer back:

```toml
# minion.toml -- these are now the defaults; shown so you know what to override
[kafka.extra]
"queued.max.messages.kbytes" = "2048"     # librdkafka default 65536 == 64 MB per partition
"queued.min.messages"        = "200"      # librdkafka default 100000
"fetch.message.max.bytes"    = "262144"
"fetch.max.bytes"            = "2097152"
"receive.message.max.bytes"  = "4194304"
"statistics.interval.ms"     = "0"
```

**Messages are consumed concurrently**, bounded by `max_concurrent_runs`. The consumer used
to await each agent run inline before pulling the next, so it held a concurrency of one no
matter how many worker replicas sat underneath it — 2.00 runs/s where the REST path measured
12.35 on the same binary and the same workload. A permit is taken *before* a message is
pulled, so the in-process backlog stays bounded by configuration rather than by broker
throughput.

Concurrency means messages finish out of order, so offsets commit their **contiguous prefix**
only: complete 1, 2 and 4, and the committed offset is 2. A crash replays 3 and 4. That is
at-least-once, deliberately — agent runs are not idempotent, so duplicate work is recoverable
and lost work is not.

### If you do want a local broker

`docker-compose.broker.yml` is exactly that, with the heap already capped:

```bash
docker compose -f docker-compose.yml -f docker-compose.broker.yml up
```

```yaml
  kafka:
    image: apache/kafka:3.7.2
    environment:
      KAFKA_HEAP_OPTS: "-Xmx512m -Xms128m"   # image default is -Xmx1G -Xms1G
```

`-Xms128m` lets the JVM start small and grow only if it needs to. On an empty dev topic that
is the difference between ~800 MB and ~200 MB, per stack.

## Container

```bash
docker build -t minion:latest .
docker run --rm --env-file .env -p 8080:8080 minion:latest serve --api

# A configured team: mount the TOML and point MINION_CONFIG at it.
docker run --rm --env-file .env \
  -v "$PWD/minion.toml:/etc/minion/minion.toml:ro" \
  -e MINION_CONFIG=/etc/minion/minion.toml \
  -p 8080:8080 minion:latest serve --api

# Without the Kafka connector: smaller, and a much shorter build.
docker build --build-arg FEATURES="" -t minion:norkafka .
```

Multi-stage with `cargo-chef` dependency caching, producing a statically linked
musl binary on `scratch` — no shell, no package manager, no libc, running as
uid 65534. The build **fails** rather than shipping a container that cannot start:
it asserts the ELF has no `NEEDED` entries. That assertion is what keeps the
vendored OpenSSL honest — plain `ssl` would link `libssl` dynamically and break
`scratch` at container start rather than at build time. It deliberately does not
use `ldd`: Rust's musl target emits a *static-pie* binary, and busybox `ldd`
prints the musl loader for those even though they are fully self-contained.

Docker will quote three different numbers for this image, and only one of them
is the filesystem:

```bash
docker images minion-minion:latest                              # 37 MB   -- includes attestation manifests
docker image inspect minion-minion:latest --format '{{.Size}}'  # 10.6 MB -- compressed layers: what a pull transfers
docker create --name m minion-minion:latest && docker export m | wc -c   # 26.3 MB -- the actual filesystem
```

The exported filesystem is the one to trust; the other two answer different
questions and are easy to misread as the image being larger or smaller than it
is. (Older Docker versions reported `.Size` as uncompressed content, so this
advice depends on the version — measure, do not assume.)

The image grew from 12.8 MB. Three things did it, and each was bought
deliberately: `opt-level = 3` (~30% less CPU per run), a vendored OpenSSL so a
*secured* external broker is reachable at all, and keeping the symbol table so
the shipped binary can be profiled. All three are `.text` and metadata, which is
file-backed and shared per node — see [Footprint and cold start](#footprint-and-cold-start)
for why that is close to free while anonymous memory is not.

The build verifies static linkage by asserting the ELF has no `NEEDED` entries.
It deliberately does not use `ldd`: Rust's musl target emits a *static-pie*
binary, and busybox `ldd` prints the musl loader for those even though they are
fully self-contained.
