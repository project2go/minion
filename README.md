# minion

A headless, agentic tool-calling runtime in Rust. One small static binary that
runs an LLM ReAct loop over typed Rust tools, triggered from the CLI, Kafka,
HTTP, or a cron schedule. No UI, no TUI, no flow-graph framework.

## Architecture

```
                 triggers                 the brain                  skills
   ┌──────────────────────────┐    ┌──────────────────────┐   ┌──────────────────┐
   │ CLI      (one-shot)      │    │                      │   │ http_request     │
   │ Kafka    (INPUT_TOPIC)   │───▶│  ReactLoop           │──▶│ sql_query        │
   │ REST     (POST /execute) │    │   ├─ Brain           │   │ file_access      │
   │ Cron     (schedule)      │    │   └─ ToolRegistry    │   │ kafka_publish    │
   └──────────────────────────┘    │                      │   │ mcp: <server>__* │
                                   └──────────────────────┘   └──────────────────┘
```

The decision layer never depends on the transport layer. `ReactLoop` talks to
two traits — `Brain` (a completion provider) and `ToolRegistry` — which is why
the entire agent is unit-testable with no provider, broker, or database.

### The loop

```
history := [user prompt]
repeat up to MAX_TURNS:
    content := brain.complete(preamble, history, tool schemas)
    if content has no tool calls -> return its text        (terminal)
    append the assistant turn to history
    run every requested tool concurrently
    append each result as a tool_result message
-> MaxTurnsExceeded
```

Two properties are load-bearing:

- **Tool failure is not run failure.** A tool that errors hands its error text
  back to the model as an ordinary tool result. Models routinely recover by
  fixing arguments or changing approach; aborting would throw that away.
- **The turn budget is enforced by the runtime, never by the prompt.** A model
  cannot talk its way past `MAX_TURNS`.

## Quick start

```bash
cp .env.example .env      # then set MINION_LLM__API_KEY
cargo run -- check        # validate config and print the assembled toolbelt
cargo run -- run --prompt "Summarize the last 10 rows of the orders table"
cargo run -- serve --api  # daemon: REST trigger + health + heartbeat
```

### Modes

| Command | Behaviour |
|---|---|
| `minion run --prompt "..."` | One shot. Prints the answer, exits 0/1 on success/failure. `--json` for the full transcript. |
| `minion serve --api` | `POST /execute` on `:8080`. |
| `minion serve --kafka` | Consumes `INPUT_TOPIC`, publishes results to `OUTPUT_TOPIC`. |
| `minion serve --cron` | Runs the configured prompt on a schedule. |
| `minion check` | Validates config and wiring, then exits. Good preflight. |

Flags are additive with configuration: a flag can enable a trigger, but
omitting it never disables one that config turned on. Several can run at once.

### REST

```bash
curl -s localhost:8080/execute \
  -H 'content-type: application/json' \
  -d '{"prompt":"Sync users","correlation_id":"req-1"}'
```

Returns the run envelope (`ok`, `output`, `turns`, `tool_calls`, …). HTTP status
mirrors `ok`, so ordinary retry/alerting tooling works without parsing bodies.
Pass `"background": true` to get `202 Accepted` immediately instead — useful
when the caller times out faster than the agent finishes.

### Kafka

Messages may be `{"prompt": "...", "correlation_id": "..."}` or plain text, so
the agent drops onto an existing topic without rewriting its producers. The
message key is used as the correlation id when the body has none. Offsets are
committed after the result is published (at-least-once): duplicate work is
recoverable, lost work is not.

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

## Observability

- `GET /healthz` — liveness. 200 as soon as the process is up, *including*
  during startup, so a slow boot is not restart-looped.
- `GET /readyz` — readiness. 503 until wiring completes, and 503 again the
  moment shutdown begins. That combination is what drains traffic without
  triggering a restart.
- Heartbeat every `HEARTBEAT_SECS` to `tracing`, and optionally to a Kafka
  monitor topic so liveness is visible from the data plane.
- Structured JSON logs by default (`JSON_LOGS=false` for human-readable).
- SIGINT/SIGTERM: fail readiness → cancel triggers → drain within the grace
  period → flush the Kafka producer.

## Configuration

Layered, later wins: defaults → `minion.toml` → `MINION_*` env vars, where `__`
denotes nesting (`MINION_LLM__MAX_TURNS` → `llm.max_turns`). `OPENAI_API_KEY`
and `DATABASE_URL` are honoured as aliases. See `.env.example`.

Any OpenAI-compatible endpoint works by setting `BASE_URL` — DeepSeek, vLLM,
Ollama, Groq, Together. Set `FAST_MODEL` to get automatic fallback when the
primary model errors.

## Tests

```bash
cargo test      # 116 unit tests, no network, no broker, no database
cargo clippy --all-targets
```

The suite covers the loop's control flow against a scripted brain (tool
dispatch, parallel calls, turn-budget enforcement, hallucinated tools, provider
failure), every tool guard, the axum routers via `oneshot`, Kafka payload
handling, cron expression normalization, and the heartbeat on a paused clock.
`sql_query` is exercised against a real in-memory SQLite database.

## Container

```bash
docker build -t minion:latest .
docker run --rm --env-file .env -p 8080:8080 -p 9090:9090 minion:latest serve --api
```

Multi-stage with `cargo-chef` dependency caching, producing a statically linked
musl binary on `scratch` — no shell, no package manager, no libc, running as
uid 65534.

Measured image content: **12.5 MB uncompressed** (11.7 MB binary + CA bundle),
**5.6 MB compressed** (what a `docker pull` transfers). Note that
`docker images` may display a larger figure (~18 MB) because the containerd
image store counts attestation manifests; `docker inspect --format '{{.Size}}'`
and the exported filesystem are the accurate numbers.

The build verifies static linkage by asserting the ELF has no `NEEDED` entries.
It deliberately does not use `ldd`: Rust's musl target emits a *static-pie*
binary, and busybox `ldd` prints the musl loader for those even though they are
fully self-contained.
