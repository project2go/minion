# Minion — Performance & Footprint Optimization Plan

**Status:** analysis complete; Phases 0-4 implemented 2026-08-16 - see [§10](#10-implementation-record)
**Addendum:** 2026-08-15 — F17–F20 added (unbundle the broker, external bus, container minimisation) after measuring the deployment rather than the process
**Analysed commit:** `5ba3524` + uncommitted working tree (skills/, team/, tests/)
**Date:** 2026-08-15
**Goal:** minimum RAM per instance, fastest cold start, highest runs/second — so that a
cluster node can pack as many `minion` containers as possible without OOM.

This document is both an **analysis report** and a **development requirement**. Every
finding carries a measured baseline, a target, and a test that must fail before the fix
lands and pass after. Work the phases in order; each phase is independently shippable.

---

## 1. Executive summary

Minion is already an unusually lean Rust service: a 12.7 MB static binary on `scratch`,
**7.2 MB idle RSS**, **18 ms** in-process startup, 4 threads, and hard ceilings on history,
tool output and transcript size. The obvious things have been done.

What is left is not sloppy code. It is **defaults** — of the C library underneath, of the
libc it is linked against, of Cargo's feature resolution, and of minion's own config — plus
one `.await` in the wrong place:

| # | Problem | Measured | After fix (measured or projected) |
|---|---|---|---|
| **F17** | The stack bundles a Kafka broker sized by JVM default, not by workload | **787 MB** serving a 3.5 MB agent | **0 MB** — external bus ✅ measured |
| **F19** | Kafka is an optional edge capability but a mandatory compile-time dependency | every build links librdkafka; §2.9 shows nothing internal uses it | `kafka` feature, default off |
| **F1** | librdkafka consumer fetch queue is un-tuned | **88 MB RSS** on a backlogged topic | **11 MB** ✅ measured |
| **F8** | musl's `mallocng` on an allocation-heavy workload | **47.5 ms CPU/run** vs 26.5 on glibc | **1.8× faster** ✅ measured |
| **F2** | The Kafka trigger awaits each run inline — one at a time | **2.00 runs/s** vs 12.35 on REST, same config | **6×** ✅ measured on REST |
| **F7** | `opt-level = "z"` trades runtime speed for binary bytes | **30.25 ms CPU/run** vs 21.25 at `opt-level=3` | **−30% CPU** ✅ measured |
| **F3** | Console tracing serializes the whole history every turn, with zero subscribers | +15% CPU/run, +3.6 MB RSS | ~0 ✅ measured by A/B |
| **F4** | Whole history + all tool schemas deep-cloned per turn | 4.00 → 6.35 ms CPU per LLM call as history grows | flat (projected) |
| **F16** | `max_concurrent_runs = 4` but worker `replicas = 1` — the defaults contradict | 2.05 runs/s where 12.35 was configured | **6×** ✅ measured |
| **F5** | One `reqwest`+rustls client, root store and connection pool **per model** | 14–17 ms of an 18 ms startup; 750 `open()` at boot, 738 in `/etc/ssl/certs` | ~5 ms (projected) |

Five of these are changes of a few lines each, and **none of them touch the agent runtime**:

- **F17** — deleting one service from `docker-compose.yml`. Recovers **~1.5 GB** across the
  two stacks on this host — more than every other finding in this document combined, and
  the reason §2.8 was added.
- **F1** — five librdkafka properties. The difference between ~5 and ~45 instances per GB
  of node memory.
- **F8** — one `#[global_allocator]`. Up to 45% off CPU per run.
- **F7** — one word in `Cargo.toml`. A measured 30% off CPU per run.
- **F16** — two default values that currently disagree with each other, costing 6× on the
  throughput the config already claims to offer.

**Stacking the two CPU items:** the shipped binary (musl, `opt-level="z"`) costs **47.5 ms
per run**. glibc alone brings that to 26.5–31 ms, and `opt-level=3` brings glibc to
**21.25 ms**. A musl build with `mimalloc` and `opt-level=3` should land in the same
neighbourhood — plausibly **better than 2× the current throughput per core, from build
configuration alone**. That projection is the first thing Phase 1 should confirm or kill.

Together these are perhaps two days of work and carry most of the value in this document.
Everything else is refinement on top.

The headline number to hold onto: a Kafka-triggered minion consuming a real backlog uses
**88 MB**, not the 7 MB the idle process suggests, and `docker-compose.yml` currently
grants it a 512 MB limit — hiding the problem rather than surfacing it.

---

## 2. Measured baseline

All numbers from the shipped image `minion-minion:latest` (12.7 MB static-musl binary on
`scratch`), on Linux 6.8, `--memory=512m`, `worker_threads=2`. Method in §9.

### 2.1 Size and startup

| Metric | Value |
|---|---|
| Image, uncompressed layers | 19.0 MB (binary 12.7 MB + CA bundle 197 KB + skills 24.6 KB) |
| Image, compressed content | 6.07 MB |
| Binary | 12,722,832 B, static-pie, stripped |
| — `.text` | 12,169,248 B |
| — `.data` | 549,568 B |
| — `.bss` | 77,064 B |
| Resident *file* pages at idle | 6,096 KB — **half the binary is never touched** |
| Process init → `minion ready` | **18 ms** (14–17 ms of it is model-catalogue construction) |
| Full `minion check` process lifetime | 90–140 ms |
| `docker run … check` wall clock | 0.81–1.12 s (dominated by container create, not the app) |
| Syscalls during `check` | 6,097 — incl. **750 `open`** (738 of them in `/etc/ssl/certs`), 767 `stat`, 1,613 `read` |
| Crates in the real build graph | 266 (374 in `Cargo.lock`, which spans all targets) |

### 2.2 Memory

| Configuration | VmRSS | RssAnon | VmSize | Threads |
|---|---|---|---|---|
| Idle, 2 worker threads, file+http tools | 7,244 KB | 1,212 KB | 19,528 KB | 4 |
| Idle, 8 worker threads | 7,344 KB | 1,272 KB | 32,068 KB | 10 |
| Idle, team enabled | 7,208 KB | 1,224 KB | 19,548 KB | 4 |
| Idle, Kafka enabled (no broker) | 9,028 KB | 1,780 KB | 23,568 KB | 12 |
| **Kafka, consuming a 60k-message backlog** | **87,676 KB** | **79,712 KB** | — | 11 |
| **Same, with 5 librdkafka properties set** | **11,044 KB** | **3,144 KB** | — | 11 |
| Console enabled, after 20 runs | 11,304 KB | — | — | — |
| Console disabled, after 20 runs | 7,704 KB | — | — | — |

cgroup `memory.current` at idle is only 1.63 MB, because the 6 MB of binary text is
file-backed page cache shared by every container running the same image. **Anonymous
memory is the number that limits density**, and it is where F1 lives.

Memory is stable under load — 1,200 runs moved RSS from 7,568 KB to 8,184 KB and it stayed
there. There is no leak. The ceilings in `RunLimits` work.

### 2.3 Throughput

Two workloads. First, short 3-turn runs at the default single replica:

| Test | Result |
|---|---|
| 200 runs, 8-way offered concurrency, default config | 26.4 s → **7.5 runs/s** |
| Single run, 3 turns, in isolation | 89 ms |
| Fake provider's own ceiling (control) | 114 req/s — *not* the bottleneck |

7.5 runs/s × 133 ms ≈ 1.0: the process ran **exactly one run at a time** while eight were
offered.

Second, 9-turn runs, 40 runs at 8-way offered concurrency, varying only the concurrency
configuration and the trigger:

| Trigger | `replicas` | `max_concurrent_runs` | Throughput | RSS after load |
|---|---|---|---|---|
| REST | 1 | 8 | 2.05 runs/s | 7,740 KB |
| REST | 8 | 4 *(default)* | 7.20 runs/s | 8,996 KB |
| REST | 8 | 8 | **12.35 runs/s** | 9,704 KB |
| **Kafka** | **8** | **8** | **2.00 runs/s** | 12,128 KB† |

† Kafka row measured with the [F1](#f1) buffer properties already applied; untuned it is
88 MB.

Three conclusions: replicas work and cost ~250 KB each ([F16](#f16)); the default
`max_concurrent_runs = 4` throttles them by 42% ([F16](#f16)); and the **Kafka trigger
ignores them entirely** ([F2](#f2)) — 2.00 runs/s is the single-replica serial rate.

The 12.35 figure is harness-limited: 12.35 × 9 LLM calls = 111 req/s against a fake provider
that tops out at 114. The real REST ceiling at 8 replicas is higher than measured.

### 2.4 CPU cost per run, as a function of conversation length

Console disabled, 64 KB tool payloads, `max_history_messages=200` so nothing compacts:

| Tool turns | LLM calls | CPU per run | CPU per LLM call |
|---|---|---|---|
| 2 | 3 | 12.0 ms | 4.00 ms |
| 8 | 9 | 48.0 ms | 5.33 ms |
| 16 | 17 | 108.0 ms | **6.35 ms** |

Fitting `cost = a·n + b·n²` gives `a ≈ 3.5 ms`, `b ≈ 0.17 ms`. The quadratic term is a
third of the cost by turn 17 and dominates past turn ~21. That is the per-turn re-clone
and re-serialization of the entire history (F3, F4). `max_history_messages = 40` caps the
blow-up, but caps it at 40 messages × up to 8 KB each.

### 2.5 libc / allocator

Identical source, identical release profile, same host, same workload (9 turns, 8 tool
calls, 66,120 bytes of tool output — verified equal by response envelope), alternating runs:

| Build | CPU/run | RSS |
|---|---|---|
| `x86_64-unknown-linux-musl`, static (**shipped**) | 48.0 / 47.0 ms | 7.7 MB |
| `x86_64-unknown-linux-gnu`, dynamic | **26.5 / 26.5 ms** | 12.4 MB |

See [F8](#f8). Note this means every container-measured CPU figure elsewhere in §2 is
inflated ~1.8× by the shipped allocator; the *relative* comparisons remain valid.

### 2.6 Compiler optimization level

Same source, gnu target, only `opt-level` changed; alternating runs on the same workload:

| Build | CPU/run | `.text` | VmRSS |
|---|---|---|---|
| `opt-level = "z"` (**shipped**) | 29.5 / 31.0 ms | 11.95 MB | 12.9 MB |
| `opt-level = 3` | **20.5 / 22.0 ms** | 18.45 MB | 14.4 MB |

See [F7](#f7). The `VmRSS` rise is file-backed `.text`, which the node pays for once across
all containers of the image — not per instance.

### 2.7 Build cost

| Metric | `opt-level = "z"` | `opt-level = 3` |
|---|---|---|
| Cold `cargo build --release` (gnu, `lto="fat"`, `cu=1`) | **17 m 58 s** | **24 m 27 s** |
| Peak build RSS | 1,170 MB | 1,355 MB |
| Binary | 12,505,200 B | 19,002,736 B |
| `.text` | 11,949,004 B | 18,451,414 B |

The 18-to-24-minute link is itself a cost worth attacking; `aws-lc-sys` and `librdkafka` are
the two large C builds inside it (see [F6](#f6)), and removing the former is the main lever.

### 2.8 The stack around the process

Everything above measures the *process*. Measured on this host on 2026-08-15, every instance
idle, the **deployment** looks like this:

| Container | cgroup `memory.current` | Process VmRSS | RssAnon | Share of stack |
|---|---|---|---|---|
| `minion-minion-1` | 3.66 MB | 10.2 MB | 2.2 MB | **0.4%** |
| `minion-postgres-1` | 17.6 MB | — | — | 2.1% |
| **`minion-kafka-1`** | **787 MB** | **812.7 MB** | **785.4 MB** | **97.5%** |

The second stack on the same host (`minion-test-*`) repeats it: 2.3 MB of agent behind
702 MB of broker. Two development stacks hold **~1.5 GB of JVM heap** to serve 6 MB of agent.

The broker is not sized for the workload. It is sized by the image default:

```
$ tr '\0' '\n' < /proc/$(docker inspect -f '{{.State.Pid}}' minion-kafka-1)/cmdline | grep Xm
-Xmx1G
-Xms1G
```

`-Xms1G` commits the whole gigabyte at startup, and because it equals `-Xmx` the JVM never
gives it back. The topics are empty. The memory is reserved, not used.

Per-container Docker overhead, which no amount of Rust affects:

| Component | Per instance |
|---|---|
| `containerd-shim` | 11.9 MB |
| `docker-proxy` (one per published port) | ~4.2 MB |
| `dockerd` + `containerd` (fixed, amortized across all containers) | 270 MB |

**The shim costs 3.4× the agent it supervises**, and two published ports cost 8.4 MB against
a 3.5 MB container. Summed, one deployment holds **808 MB across three containers** plus
**44 MB** of shims and proxies — against 3.5 MB of agent.

This is the context in which the rest of this document should be read. The findings below are
real and worth doing, but F1's 77 MB is a rounding error beside the broker, and the
per-container Docker overhead alone exceeds the tuned process footprint by 3–5×. **Density is
decided by what is co-located with minion, not by minion.** See [F17](#f17)–[F20](#f20).

### 2.9 Where Kafka actually sits in the job flow

Before proposing that the broker leave the deployment, the question that decides whether
that is a packaging change or a redesign: **does anything internal depend on it?** Traced,
not assumed:

```
cli / rest / cron / kafka        four triggers, independent, all optional
        |
        +-> AppState::execute()                      src/runtime.rs:226
              +-> WorkerPool::execute()               routing across replicas
                    +-> WorkerHandle::submit()        src/worker.rs:212
                          +-> tokio::sync::mpsc       bounded, capacity 64   src/worker.rs:330
                                +-> Worker::run()     one ReactLoop per worker
                                      +-> Semaphore(max_concurrent_runs)     src/runtime.rs:167
```

**Kafka is not in that path.** The internal queue is a per-worker bounded
`tokio::sync::mpsc` channel; the concurrency bound is an in-process `Semaphore`; delegation
between team members re-enters through the same `submit()` (`src/worker.rs:278-280`); team
mailboxes are in-memory `VecDeque`s (`src/team/mod.rs:173-175`). Nothing is serialized to a
broker to move work from one part of the process to another. The cron trigger calls
`state.execute(...)` directly (`src/triggers/cron.rs:42`) — it does not enqueue to a topic.

Kafka appears in exactly five places. Every one is at the process boundary, and every one is
behind `Option<Arc<dyn EventPublisher>>`:

| Site | Direction | Purpose |
|---|---|---|
| `src/triggers/kafka.rs:133-196` | ingress | consume a topic as a trigger — one of four |
| `src/triggers/kafka.rs:90-101` | egress | publish the run envelope to `output_topic` |
| `src/triggers/cron.rs:53` | egress | publish the cron run's envelope |
| `src/main.rs:296-311` | egress | heartbeats to `monitor_topic` |
| `src/tools/kafka.rs:126` | egress | the agent-callable `kafka_publish` tool |

`src/runtime.rs:127-131` already tolerates the producer being absent: it warns and carries
on. `state.publisher` is an `Option`, and all five call sites are `if let Some(..)`.

**Conclusion: there is no internal job queue to replace.** Kafka is already what it should
be — an optional capability at the edge, reachable over the network, with an in-process
runtime that neither knows nor cares whether a broker exists. Nothing needs redesigning and
nothing needs a replacement queue.

What is wrong is everything *around* that fact:

- the dependency is compiled in unconditionally, so every build pays for a capability most
  deployments never enable — [F19](#f19), which this analysis promotes to **S1**;
- `docker-compose.yml` enables the trigger and supplies a broker, so the optional capability
  looks mandatory to anyone reading the repo — [F17](#f17);
- two egress paths have no non-Kafka sink, so turning Kafka off silently discards output —
  [F21](#f21).

The work is to make the build, the defaults and the documentation agree with an architecture
that is already correct. That is a much smaller and safer job than it first appeared, and it
is the reason this addendum reorders Phase 1B.

**Target shape, stated once so the findings below can be checked against it.** Kafka becomes
one opt-in connector to a *remote* broker, with two halves and nothing else:

| | Mechanism | Today | After Phase 1B |
|---|---|---|---|
| **subscribe**, process-level | `triggers::kafka` consumer loop — externally-driven work | always compiled, on by default in compose | behind `--features kafka`, off by default, broker supplied by the operator |
| **subscribe**, model-invoked | `kafka_read` / `kafka_ack` tools ([F22](#f22)) | **does not exist** | behind the same feature, own group and own topic allowlist |
| **publish** to a remote topic | `kafka_publish` tool (`KafkaTool`) | always compiled | behind the same feature |
| broker in the deployment | `docker-compose.yml:4-28` | bundled, 787 MB | none — external only, opt-in overlay for a lab |
| internal job queue | `tokio::sync::mpsc` + `Semaphore` | already correct | **unchanged** |

**Decided: the subscribe half becomes a tool the model invokes.** The existing consumer is
a *process-level trigger* — it starts at boot and feeds `AppState::execute`. That stays, as
the ingress path for externally-driven work. Alongside it, [F22](#f22) specifies
`kafka_read` / `kafka_ack`: tools the model calls mid-run to pull messages from a remote
topic into its own reasoning. The trigger answers "someone sent us work"; the tool answers
"go look at that topic and tell me what's on it". They are different capabilities and both
belong in the `kafka` feature.

---

## 3. Findings index

Severity: **S1** = blocks density/throughput goal · **S2** = significant · **S3** = worth doing.

| ID | Severity | Location | Problem | Primary gain |
|---|---|---|---|---|
| [F1](#f1) | S1 | `src/triggers/kafka.rs:109-119` | librdkafka fetch-queue defaults (64 MB/partition) | **−77 MB RSS** |
| [F8](#f8) | S1 | Dockerfile / no `#[global_allocator]` | musl `mallocng` costs 1.8× the CPU of glibc | **−21 ms CPU/run** |
| [F2](#f2) | S1 | `src/triggers/kafka.rs:132-196` | Kafka consumer awaits each run inline | **6× throughput** |
| [F16](#f16) | S1 | `src/config.rs:871-873`, `src/config.rs:931` | `max_concurrent_runs=4` but `replicas=1` — defaults contradict | **6× throughput** |
| [F3](#f3) | S1 | `src/llm/loop.rs:665-670`, `src/monitor/trace.rs:160` | full-history JSON rendered per turn with no subscribers | **−15% CPU, −3.6 MB** |
| [F4](#f4) | S1 | `src/llm/engine.rs:80-82` | history + tool schemas deep-cloned per turn | removes O(n²) |
| [F15](#f15) | S2 | *(absent)* | 382 tests, **zero** benchmarks or perf regression tests | protects everything above |
| [F5](#f5) | S2 | `src/llm/models.rs:34,45,89,102`; `src/tools/mcp.rs:177` | one HTTP client + root store per model | **−10 ms start**, −N pools |
| [F6](#f6) | S2 | `Cargo.toml` (reqwest/rig features) | **two** crypto backends linked: `aws-lc-rs` *and* `ring` | binary size, build time |
| [F7](#f7) | S2 | `Cargo.toml` `[profile.release]` | `opt-level = "z"` costs 30% runtime speed | **−30% CPU/run** |
| [F9](#f9) | S2 | `src/tools/sql.rs:49-51` | eager pool connect at boot; `max_connections(5)` hardcoded | start time, DB load |
| [F10](#f10) | S2 | `src/monitor/trace.rs:31-38` | trace ring: 500 × 8 KB always allocated | −3.6 MB |
| [F11](#f11) | S3 | `src/llm/loop.rs:806` | every tool payload retained twice | up to 800 KB/run |
| [F12](#f12) | S3 | `src/llm/loop.rs:799` | `Vec::remove(0)` on the transcript | O(n) per call |
| [F13](#f13) | S3 | `src/llm/resilient.rs:58,99-145` | async mutex taken twice per completion | cross-worker contention |
| [F14](#f14) | S3 | `src/main.rs:109-117` | 2 MB default stack per tokio thread | −12 MB VSZ at 8 threads |
| [F17](#f17) | S1 | `docker-compose.yml:4-28` | the stack bundles a 1 GB-heap Kafka broker per deployment | **−787 MB per stack** |
| [F18](#f18) | S1 | `Cargo.toml` (rdkafka features) | no TLS/SASL — cannot reach a *secured* external broker | unblocks F17 |
| [F19](#f19) | **S1** | `Cargo.toml`, `src/triggers/kafka.rs`, `src/tools/kafka.rs` | an optional capability is a mandatory dependency — `rdkafka` is unconditional | makes "Kafka is optional" true in the build |
| [F20](#f20) | S2 | `docker-compose.yml:42-89` | deployment unit sized for the bundled stack | −384 MB limit, −4.2 MB proxy |
| [F21](#f21) | S2 | `src/triggers/cron.rs:53`, `src/main.rs:296-311` | cron results and heartbeats have **no sink** without a broker | correctness, not footprint |
| [F22](#f22) | new | `src/tools/kafka.rs` *(new)* | `kafka_read`/`kafka_ack` — the subscribe half as a tool the model invokes | capability; 4 footprint constraints |

### 3.1 Index by file

For grepping while working. Files not listed were reviewed and need no change.

| File | Lines | Finding | What to do there |
|---|---|---|---|
| `Cargo.toml` | `[dependencies]` | [F6](#f6) | drop `rig-core/rustls`; `reqwest/rustls-no-provider` + `rustls/ring` |
| `Cargo.toml` | `[dependencies]` | [F8](#f8) | add `mimalloc` for `target_env = "musl"` |
| `Cargo.toml` | `[profile.release]` | [F7](#f7) | `opt-level = "z"` → `3`; keep lto/cu/panic |
| `src/main.rs` | 109–117 | [F14](#f14) | `thread_stack_size(512 * 1024)` |
| `src/main.rs` | `main()` | [F6](#f6) | install the rustls `ring` `CryptoProvider` |
| `src/config.rs` | 871–873, 931 | [F16](#f16) | reconcile `max_concurrent_runs` with `replicas`; warn on mismatch |
| `src/config.rs` | `ToolsConfig` | [F9](#f9) | add `database_max_connections`, `database_idle_timeout_secs` |
| `src/triggers/kafka.rs` | 109–119 | [F1](#f1) | five density properties, applied **before** `extra` |
| `src/triggers/kafka.rs` | 132–196 | [F2](#f2) | spawn per message under the semaphore + contiguous-prefix commits |
| `src/llm/engine.rs` | 80–82 | [F4](#f4) | cache tool definitions; stop deep-cloning the history |
| `src/llm/loop.rs` | 665–670 | [F3](#f3) | gate + defer `render_request` |
| `src/llm/loop.rs` | 181–197 | [F3](#f3) | budget-aware rendering; `to_string`, not `to_string_pretty` |
| `src/llm/loop.rs` | 799 | [F12](#f12) | `VecDeque::pop_front` |
| `src/llm/loop.rs` | 806 | [F11](#f11) | stop duplicating the payload |
| `src/llm/models.rs` | 34, 45, 89, 102 | [F5](#f5) | inject one shared `reqwest::Client` via `ClientBuilder::http_client()` |
| `src/llm/resilient.rs` | 58, 99–145 | [F13](#f13) | atomic breaker state, no `.await` |
| `src/monitor/trace.rs` | 31–40 | [F10](#f10) | smaller ring; make `MAX_DETAIL_BYTES` configurable |
| `src/monitor/trace.rs` | 160–192 | [F3](#f3) | `wants_detail()`; lazy `detail` |
| `src/tools/mcp.rs` | 177 | [F5](#f5) | reuse the shared client |
| `src/tools/sql.rs` | 45–62 | [F9](#f9) | `connect_lazy`; configurable pool size |
| `benches/`, `tests/footprint.rs` | *(new)* | [F15](#f15) | the harness that keeps all of the above from regressing |
| `docker-compose.yml` | `deploy.resources` | §5.1, [F20](#f20) | 512 MB → 128 MB once Phase 1 lands |
| `docker-compose.yml` | 4–28 | [F17](#f17) | delete the `kafka` service; move it to an opt-in overlay with a capped heap |
| `docker-compose.yml` | 42–89 | [F20](#f20) | drop `depends_on`; publish one port; `MINION_KAFKA__ENABLED` → false |
| `docker-compose.broker.yml` | *(new)* | [F17](#f17) | opt-in local broker, `KAFKA_HEAP_OPTS="-Xmx512m -Xms128m"` |
| `Cargo.toml` | `rdkafka` features | [F18](#f18) | add `ssl-vendored` + `sasl` so a `SASL_SSL` bus is reachable at all |
| `Cargo.toml` | `[features]` | [F19](#f19) | a `kafka` feature, **default off**, so the common build skips librdkafka |
| `src/tools/kafka.rs` | 62–96 | [F19](#f19) | gate `RdKafkaPublisher`; keep `EventPublisher` and `KafkaTool` ungated |
| `src/main.rs` | 243 | [F19](#f19) | `--kafka` must fail loudly on a build without the feature |
| `src/main.rs` | 296–311 | [F21](#f21) | heartbeat needs a sink that exists without a broker |
| `src/triggers/cron.rs` | 53 | [F21](#f21) | cron envelope is dropped when there is no publisher |
| `src/tools/kafka.rs` | 43 | [F21](#f21) | `EventPublisher` is the seam — add `StdoutPublisher`, later `WebhookPublisher` |
| `src/tools/kafka.rs` | *(new)* | [F22](#f22) | `kafka_read`/`kafka_ack`, pooled consumers, ingress allowlist |
| `src/tools/registry.rs` | 29, 195 | [F22](#f22) | `invoke` carries no run context — the reason F22 uses an ack protocol |
| `README.md` | Container | [F17](#f17) | how to run against an external bus, and with no Docker at all |

Deliberately **not** findings — checked and found already correct:

- `ToolRegistry` precomputes definitions and shares tools by `Arc`; `with_policy` costs one
  map clone per worker, not one HTTP client per worker (`src/tools/registry.rs:88-165`).
- `SkillLibrary::subset` shares skills by `Arc` (`src/skills/mod.rs:274-296`).
- `Team` mailboxes are bounded `VecDeque`s with a byte cap (`src/team/mod.rs:184-200`).
- The `http_request` tool holds **one** shared `reqwest::Client` (`src/tools/http.rs:57-70`).
- `available_parallelism()` is capped at 4 so a 1-core quota on a 64-core host does not
  spawn 64 stacks (`src/config.rs:481-489`).
- `quinn`/HTTP3, `sqlx-mysql`, `tokio-tungstenite` and `jni` appear in `Cargo.lock` but
  **not** in the real build graph for this target. They are not bloat. Do not "fix" them.
- The `scratch` runtime stage, the uid-65534 user and the static-linkage assertion are
  already minimal (`Dockerfile:105-130`). [F20](#f20) changes the *compose* unit, not the
  image — the remaining image lever is the binary, via F6/F7/F19.

---

## 4. Findings in detail

### <a id="f1"></a>F1 — librdkafka fetch-queue defaults dominate RSS · S1

**Location:** `src/triggers/kafka.rs:109-119`

```rust
let mut client = ClientConfig::new();
client
    .set("bootstrap.servers", &config.brokers)
    .set("group.id", &config.group_id)
    .set("enable.auto.commit", "false")
    .set("auto.offset.reset", "earliest")
    .set("session.timeout.ms", "45000");
```

**Evidence.** Same binary, same 60,000-message backlog on a single partition, same
`--memory=512m`:

```
untuned   t=2s   RSS=  9,252 kB      tuned  t=5s   RSS= 11,264 kB
untuned   t=10s  RSS= 87,676 kB      tuned  t=10s  RSS= 11,044 kB
untuned   t=50s  RSS= 87,456 kB      tuned  t=50s  RSS= 11,056 kB
```

**Root cause.** librdkafka pre-buffers aggressively by default: `queued.max.messages.kbytes`
is 64 MB and `queued.min.messages` is 100,000 — **per partition**. The consumer fills that
buffer within seconds of subscribing to a backlogged topic and then holds it. Minion's own
`RunLimits` never see this memory; it lives in the C library.

The mismatch is structural: minion executes runs at LLM speed (hundreds of ms each) but
buffers messages at broker speed. A queue of 64 MB in front of a consumer that drains ~8
messages/second is not throughput, it is just resident memory.

**Fix.** Set density defaults in `consumer_config()`, applied *before* `config.kafka.extra`
so an operator can still override any of them:

```rust
client
    .set("queued.max.messages.kbytes", "2048")   // was 65536 (64 MB)
    .set("queued.min.messages", "200")           // was 100000
    .set("fetch.message.max.bytes", "262144")
    .set("fetch.max.bytes", "2097152")
    .set("receive.message.max.bytes", "4194304")
    .set("statistics.interval.ms", "0");
// operator overrides last
for (key, value) in &config.kafka.extra { client.set(key, value); }
```

These belong in code, not in the compose file: the wrong default is the bug, and every
deployment inherits it.

**Interaction with [F2](#f2).** These two compound. The consumer prefetches 64 MB while
draining *two messages per second*, so the buffer is always full. Fixing F2 makes it drain
faster but does not lower the prefetch ceiling — F1's fix is still required, and it is
required first, because the concurrency added in Phase 3 raises peak memory and should be
measured against an already-bounded consumer.

**Gain:** 87.7 MB → 11.0 MB (**−87%**) with no measured throughput change on this workload.
**Risk:** a smaller prefetch costs latency on a *fast*-draining consumer. Minion never
drains fast — a run is an LLM call. Make the values configurable and document the
trade-off.

---

### <a id="f2"></a>F2 — The Kafka trigger serializes every run through one consumer task · S1

**Location:** `src/triggers/kafka.rs:132-196` — specifically `handle_payload(...).await`
inline in the `recv()` loop at `src/triggers/kafka.rs:182`.

```rust
message = consumer.recv() => {
    ...
    let outcome = handle_payload(&state, &payload, key.as_deref()).await;   // <-- blocks the loop
    ...
    consumer.commit_message(&message, CommitMode::Async)
}
```

The loop receives one message, **awaits the entire agent run to completion**, commits, and
only then receives the next. No amount of worker replicas or `max_concurrent_runs` can
help: the concurrency never gets a chance to exist, because the trigger only ever has one
task in flight.

**Evidence.** Identical binary, identical config (`replicas = 8`,
`max_concurrent_runs = 8`), identical 9-turn workload, only the trigger differs:

| Trigger path | Throughput | RSS |
|---|---|---|
| `POST /execute` (REST) | **12.35 runs/s** | 9.7 MB |
| Kafka consumer | **2.00 runs/s** | 12.1 MB |

2.00 runs/s is *exactly* the serial rate — a single-replica REST configuration measured
2.05 runs/s on the same workload. **The Kafka path is a 6× throughput bottleneck, and it is
the path a cluster deployment actually uses.**

**Root cause.** The REST trigger hands each request to `WorkerPool::route()`, which picks
the least-loaded replica (`src/worker.rs:723-743`) — so REST scales with replicas exactly as
designed. The Kafka trigger never returns to `recv()` until the run finishes, so it holds a
concurrency of one no matter what is configured beneath it.

**Fix.** Spawn each message onto a task, bounded by the *existing* `max_concurrent_runs`
semaphore so peak memory stays governed by the same knob:

```rust
let permit = Arc::clone(&permits).acquire_owned().await?;   // backpressure lives here
tokio::spawn(async move {
    let outcome = handle_payload(&state, &payload, key.as_deref()).await;
    // ... commit, see below
    drop(permit);
});
```

**The real design work is offset commits, not the spawn.** Committing out of completion
order breaks the offset model: if message 5 finishes before message 3 and you commit 5, a
crash loses 3. Three viable options, in ascending order of effort:

1. **Commit a high-water mark.** Track completed offsets in a `BTreeSet`; commit the
   contiguous prefix only. Correct, at-least-once, and bounded by the semaphore.
2. **`store_offset` + librdkafka auto-commit.** Store on completion, let librdkafka commit
   periodically. Simpler, same semantics, but re-introduces `enable.auto.commit` which the
   current code deliberately disables.
3. **Partition-parallel only.** Keep the serial loop per partition and rely on partition
   count for concurrency. Zero risk, but pushes the problem onto topic topology and does
   nothing for a single-partition topic.

Recommend (1). Add a test that kills the process mid-flight and asserts no message is lost.

**Gain:** 2.00 → ~12 runs/s (**6×**) on the trigger that matters for cluster deployment,
with peak memory still bounded by `max_concurrent_runs`.

**Note on scope:** an earlier draft of this analysis proposed making `Worker::run` itself
concurrent. **That is not necessary and is not recommended.** Measurement showed the
replica mechanism already delivers the concurrency at ~250 KB per replica (see F16), and
the worker's strictly-serial run loop is what makes `pause` / `stop` / `preempt` / the
stall-watchdog tractable. Leave `Worker::run` alone.

---

### <a id="f16"></a>F16 — The default configuration cannot reach its own configured concurrency · S1

**Location:** `src/config.rs:871-873` (`max_concurrent_runs = 4`), `src/config.rs:931`
(`replicas = 1`)

The defaults disagree with each other. `max_concurrent_runs` defaults to **4**, which reads
as "this process runs four agents at once". A worker defaults to **`replicas = 1`**, and a
worker runs one task at a time — so the default process runs **one**. The semaphore can only
ever reduce concurrency; it cannot create any. A value of 4 against a single replica is
indistinguishable from a value of 1.

**Evidence.** Same binary, same 9-turn workload, 40 runs at 8-way offered concurrency:

| Configuration | Throughput | RSS after load |
|---|---|---|
| `replicas = 1`, `max_concurrent_runs = 8` | 2.05 runs/s | 7,740 KB |
| `replicas = 8`, `max_concurrent_runs = 4` *(the default cap)* | 7.20 runs/s | 8,996 KB |
| `replicas = 8`, `max_concurrent_runs = 8` | **12.35 runs/s** | 9,704 KB |

Two things follow.

**Replicas are cheap.** Eight replicas cost **+1.96 MB** — about **250 KB each** — because
`ToolRegistry::with_policy` shares tools by `Arc`, skills are `Arc`-shared, and only the
mailbox, policy view, preamble and roster entry are per-replica. The codebase already did
the hard work to make this cheap; the defaults just don't use it.

**The default cap costs 42% of throughput** even when replicas are configured: 7.20 vs
12.35 runs/s, purely because `max_concurrent_runs` defaults to 4 while 8 replicas sit
available.

**Fix.** Make the two defaults derive from one another rather than contradict:

- Default a worker's `replicas` to `max_concurrent_runs` when the operator has not said
  otherwise, or
- validate at startup and **warn loudly** when `total_replicas < max_concurrent_runs`,
  naming both numbers — an operator who sets `max_concurrent_runs = 16` and gets a
  throughput of one deserves to be told why.

Document in `minion.example.toml` that **replicas are the unit of concurrency** and cost
~250 KB each. That sentence is worth more than most of the code changes in this document.

**Caveat on the 12.35 figure.** 12.35 runs/s × 9 LLM calls = 111 requests/s, against a fake
provider that tops out at 114 req/s. The measurement is harness-limited: the real ceiling
with 8 replicas is **at least** 6×, and the true number is unknown. Re-measure with a
faster stub in Phase 0.

### <a id="f3"></a>F3 — Full history is rendered to pretty JSON every turn, for nobody · S1

**Location:** `src/llm/loop.rs:665-670`, rendering at `src/llm/loop.rs:181-197`, clipping at
`src/monitor/trace.rs:160-192`

```rust
trace.llm_request(
    turn,
    self.brain.model_name(),
    history.len(),
    render_request(&self.preamble, history),   // <-- eager, unconditional
);
```

`render_request` calls `serde_json::to_string_pretty(history)` over the **entire**
conversation. `TraceBus::publish` then `clip`s the result to 8 KB and throws the rest away.

**Evidence.** A/B on identical workloads (8 tool turns, 64 KB payloads, 20 runs each,
repeated twice):

```
console=ON    55.0 ms CPU/run    RSS 11,200 kB
console=OFF   47.5 ms CPU/run    RSS  7,548 kB
console=ON    55.0 ms CPU/run    RSS 11,304 kB
console=OFF   47.5 ms CPU/run    RSS  7,704 kB
```

**15% of all CPU spent in a run, and 3.6 MB of RSS, for a debug console that nobody had
open.** `observability.console_enabled` defaults to `true` (`src/config.rs:286-287`), so
this is what every deployment pays by default.

At `max_history_messages = 40` and `max_tool_result_bytes = 8 KB`, the worst case is
~320 KB of pretty-printed JSON allocated, formatted, and discarded **per turn**.

**Root cause.** `TraceBus` was carefully designed so that publishing is cheap when disabled
("*Free when unused*", `src/monitor/trace.rs:20-22`) — and it delivers on that. But the
*argument* is computed at the call site before `publish` can decline it. The cheapness of
the bus is bypassed by the eagerness of the caller.

**Fix — three layers, in increasing order of payoff:**

1. **Gate on subscribers, not just on config.** Add
   `TraceBus::wants_detail() -> bool` returning `enabled && tx.receiver_count() > 0`.
   A console that is switched on but not connected then costs nothing.
2. **Make detail lazy.** Change `EventDraft.detail` to `Option<Box<dyn FnOnce() -> String>>`,
   or give `RunTrace::llm_request` a closure parameter. `publish` invokes it only after it
   has decided the event will be retained.
3. **Render only what survives clipping.** `render_request` should take a byte budget and
   serialize newest-first until it is spent, rather than serializing 320 KB to keep 8 KB.
   Use `serde_json::to_string` (not `_pretty`) and let the console pretty-print client-side.

**Gain:** −15% CPU/run and −3.6 MB RSS in the default configuration, while *keeping the
console fully functional when someone is actually watching*. This is the best
effort-to-payoff item in the document.

---

### <a id="f4"></a>F4 — History and tool schemas are deep-cloned on every turn · S1

**Location:** `src/llm/engine.rs:80-82`

```rust
let mut builder = CompletionRequestBuilder::new(self.model.clone(), prompt.clone())
    .messages(prior.iter().cloned())     // clones the entire history
    .tools(request.tools.to_vec());      // clones every tool's JSON schema
```

`BrainRequest` is scrupulously borrow-based — the doc comment says "*Borrows the history
rather than cloning it*" — and then the one implementation that touches the network clones
all of it anyway, because that is what `rig`'s builder demands.

**Evidence.** The super-linear curve in §2.4: 4.00 → 5.33 → **6.35 ms** of CPU per LLM call
as the history grows from 3 to 17 messages, with console tracing *off*. Turn *k* clones
*k* messages, so a run of *n* turns performs O(n²) message clones and *n* full copies of
the tool-schema set.

Note `FallbackBrain` and `ResilientBrain` also `request.clone()` — those are cheap (the
struct is all references) and are not the problem.

**Fix.** Note first what *cannot* be avoided: the whole conversation genuinely is re-sent to
the provider every turn, so it must be serialized to a JSON body every turn. The waste is
the **extra deep copy** taken before that serialization, and the tool schemas, which never
change at all.

1. **Cache the tool-definition clone on `RigBrain`.** The tool set is fixed for a worker's
   lifetime, so `request.tools.to_vec()` rebuilds an identical `Vec<ToolDefinition>` —
   every JSON schema, every turn — for nothing. Clone it once at construction. **Do this
   regardless; it is a handful of lines and carries no risk.**
2. **Check whether `rig-core` 0.41's `CompletionRequestBuilder` can take borrowed messages**
   (`&[Message]`, `Cow`, or an `IntoIterator<Item = &Message>`). If it can, the history
   clone disappears at the call site and the fix is done. If it cannot, this is worth an
   upstream issue — the borrow-based `BrainRequest` in this codebase is the right shape and
   `rig` is what forces it back to owned values.
3. **If rig insists on owned values,** cache the *serialized* prefix instead of the messages.
   The history is append-only between compactions, so the JSON for messages `[0..k]` is
   stable and can be reused, with only the new turn's messages serialized each time.
   Invalidate on compaction. This attacks the real quadratic — the repeated serialization —
   rather than just the copy in front of it.

**Do not** reach for `Vec<Arc<Message>>` as the fix: rig's builder consumes owned `Message`
values, so `(*arc).clone()` deep-copies exactly as before. It buys nothing here.

**Gain:** (1) is free and removes *n* schema-set copies per run. (2) or (3) removes the
quadratic term — ≈⅓ of loop CPU at 17 turns, more beyond — and eliminates a per-turn
allocation spike proportional to history size, which is also what feeds the sawtooth the
allocator has to absorb (see [F8](#f8)).

---

### <a id="f5"></a>F5 — One HTTP client, TLS config and root store per model · S2

**Location:** `src/llm/models.rs:34-38, 45-49, 89-93, 102-106`; `src/tools/mcp.rs:177`

Every `build_model` / `build_resolved` call constructs its own
`openai::CompletionsClient` via `builder().api_key(..).base_url(..).build()`, and each of
those builds its own `reqwest::Client` — meaning its own rustls `ClientConfig`, its own
parsed root-certificate store, and its own connection pool. The default catalogue has two
models (`primary`, `fast`), so a default deployment does all of this twice. A configured
catalogue does it once per entry. `src/tools/mcp.rs:177` adds another
`reqwest::Client::default()` per HTTP MCP server.

**Evidence.**
- 14–17 ms of the 18 ms startup elapses between the `tool registry assembled` and
  `model catalogue assembled` log lines — that is TLS root loading and parsing, and it is
  ~90% of total startup.
- A `check` performs **750 `open`/`openat`, 767 `stat` and 1,613 `read` syscalls**.
  Attributing them by path:

  ```
  738  /etc/ssl/certs      ← 98% of all opens
    3  /etc/ssl
    1  /proc/self/cgroup   ← available_parallelism(), working as intended
    …
  255 distinct files opened
  ```

  738 opens across 255 distinct files means **the trust store is walked about three times**
  in a process whose entire job here was to validate config and exit. On a host whose
  `/etc/ssl/certs` is a directory of individual PEMs, `rustls-platform-verifier` re-walks it
  per client. The container ships a single `ca-certificates.crt` bundle so the syscall count
  is far lower there — but the *parse* still happens once per client, which is what the
  14 ms is.

**Fix.** Build one `reqwest::Client` in `AppState::build` and inject it everywhere.
`rig-core` supports this: `ClientBuilder::http_client()` exists at
`rig-core-0.41.0/src/client/mod.rs:659`. Pass the same client to every model, to the MCP
streamable-HTTP transport, and — if the timeout policies can be reconciled — to the
`http_request` tool.

**Gain:** ~10 ms off startup, one connection pool instead of N, one root store instead of N.
Also improves connection reuse against a provider that serves several models from one host,
which is the common case.

---

### <a id="f6"></a>F6 — Two complete crypto backends are linked into the binary · S2

**Location:** `Cargo.toml`, the `reqwest`, `rig-core` and `sqlx` dependency stanzas.

The real build graph contains **both** `aws-lc-rs` + `aws-lc-sys` **and** `ring`:

```
aws-lc-rs ← rustls ← hyper-rustls ← reqwest feature "__rustls-aws-lc-rs"
                                  ← reqwest feature "rustls"  ← minion, rig-core
ring      ← rustls ← sqlx-core (feature "tls-rustls-ring"), rustls-platform-verifier
```

`reqwest` 0.13 defines `rustls = ["__rustls-aws-lc-rs", "dep:rustls-platform-verifier",
"__rustls"]`, and `rig-core`'s `rustls` feature is `["reqwest/rustls", ...]`. Since Cargo
features are additive, asking either crate for `rustls` pins `aws-lc-rs` for the whole
graph — on top of the `ring` that `sqlx` already brought.

`aws-lc-sys` is a large C/assembly build; it is a significant share of both the 12.2 MB
`.text` and the container build time the Dockerfile's comments complain about.

**Fix.** Unify on `ring`:

```toml
rig-core = { version = "0.41", default-features = false, features = ["reqwest", "derive"] }  # drop "rustls"
reqwest  = { version = "0.13", default-features = false, features = [
    "json", "charset", "rustls-no-provider",
] }
rustls   = { version = "0.23", default-features = false, features = ["ring", "std", "tls12", "logging"] }
```

**Caveat that must be verified by test, not by reading:** `rustls-no-provider` means the
process must install a default `CryptoProvider` before the first client is built, or client
construction fails at runtime. Add to `main()`:

```rust
rustls::crypto::ring::default_provider().install_default()
    .expect("install rustls ring provider");
```

and cover it with an integration test that actually completes a TLS handshake — a unit test
will not catch a missing provider.

**Gain:** removes `aws-lc-rs` + `aws-lc-sys` from the graph. Expect a meaningful `.text`
reduction and a materially shorter cold Docker build. Measure both; do not assume.

**Also worth evaluating in the same pass:** `rustls-platform-verifier` pulls
`rustls-native-certs` to read the OS trust store at runtime. For a `scratch` container that
ships exactly one known CA bundle, `webpki-roots` (compiled-in) removes the filesystem walk
and the certificate-parsing cost from startup entirely. Trade-off: operators can no longer
inject a corporate root by mounting it. Make it a Cargo feature, defaulting to the current
behaviour.

---

### <a id="f7"></a>F7 — `opt-level = "z"` costs 30% of runtime speed · S2 *(measured)*

**Location:** `Cargo.toml` `[profile.release]`

```toml
opt-level = "z"     # optimize for size
lto = "fat"
codegen-units = 1
panic = "abort"
strip = "symbols"
```

`lto = "fat"`, `codegen-units = 1`, `panic = "abort"` and `strip` are all correct and should
stay. `opt-level = "z"` is the odd one out: it disables loop vectorization and suppresses
most inlining, buying binary bytes with runtime speed.

**Evidence.** Both variants built from the same source, gnu target, everything else in the
profile unchanged; benchmarked alternately on the same workload:

| | `opt-level = "z"` | `opt-level = 3` | Δ |
|---|---|---|---|
| CPU per run | 29.5 / 31.0 ms | **20.5 / 22.0 ms** | **−30%** |
| `.text` | 11,949,004 B | 18,451,414 B | **+54%** |
| Binary | 12,505,200 B | 19,002,736 B | +52% |
| `VmRSS` | 12.9 MB | 14.4 MB | +1.5 MB |
| Startup (`check`) | 0.04 s | 0.04–0.05 s | — |
| Cold build | 17 m 58 s | 24 m 27 s | +36% |

**30% of runtime CPU, for binary bytes.** For the stated goal that is a bad trade, and the
`+1.5 MB VmRSS` is less alarming than it looks — see below.

**Why the size cost is nearly free at cluster scale.** The extra 6.5 MB is `.text`, which is
**file-backed**. `VmRSS` counts those pages per process, but the physical pages are page
cache **shared by every container running the same image on the node** — which is exactly
why the idle container's cgroup `memory.current` was **1.63 MB** while its `VmRSS` read
7.2 MB (§2.2). The scheduler charges the anonymous memory; the binary is paid for once per
node, not once per instance. Meanwhile the CPU saving is per-run and per-instance.

**Fix.** Adopt `opt-level = 3`.

Two refinements worth measuring in the same pass, neither blocking:

- **`opt-level = "s"`** is the untested middle ground. If it captures most of the 30% at a
  fraction of the 54%, prefer it. Cheap to test now that the harness exists; do not
  block the change on it.
- **`strip = "debuginfo"`** instead of `"symbols"`. The symbol table is small, and its
  absence actively hampered this analysis — a stripped binary cannot be profiled with
  `perf`, which is why every CPU number here is whole-process rather than attributed to a
  function.

Watch the image size: 19 MB → ~25.5 MB uncompressed. That affects pull time on a cold node
once, not steady-state density.

---

### <a id="f8"></a>F8 — musl's allocator costs 1.8× the CPU of glibc · S1

**Location:** Dockerfile (musl static target); no `#[global_allocator]` anywhere.

**Evidence.** The *same source*, the *same release profile* (`opt-level="z"`, `lto="fat"`,
`codegen-units=1`), built for `x86_64-unknown-linux-musl` (static, what ships) and for
`x86_64-unknown-linux-gnu` (dynamic), run on the same host against the same fake provider,
alternating, twice each:

| Build | CPU per run | Wall per run | RSS |
|---|---|---|---|
| musl static (shipped) | 48.0 ms | 549 ms | 7,692 KB |
| glibc dynamic | **26.5 ms** | 511 ms | 12,356 KB |
| musl static (shipped) | 47.0 ms | 568 ms | 7,768 KB |
| glibc dynamic | **26.5 ms** | 484 ms | 12,548 KB |

Both binaries did provably identical work — 9 turns, 8 tool calls, 66,120 bytes of tool
output, `ok=true` — verified by comparing response envelopes.

**musl spends 1.8× the CPU per run.** This is the single largest CPU finding in the
document, larger than F3 and F4 combined.

**Root cause.** musl's `mallocng` is written for size, correctness and low fragmentation,
not for multithreaded throughput; it is a well-known several-fold slowdown for
allocation-heavy Rust services. Minion's hot path is close to its worst case: per turn it
allocates a full history clone (F4), a full pretty-JSON rendering of the history (F3), a
clipped copy of that, tool payload strings and their duplicates (F11) — sawtooth
allocation of medium and large blocks, from several threads, at LLM cadence.

**Caveat, stated honestly:** this comparison changes two things at once — libc *and*
static-vs-dynamic linking. The allocator is the overwhelmingly likely cause (the CPU
signature is characteristic and the workload is allocation-bound), but the clean experiment
is musl+mimalloc vs musl+mallocng, and that is what Phase 1.7 runs before adopting.

Note also the RSS direction: glibc is **faster but 4.7 MB fatter**, largely per-thread
`ptmalloc` arenas. Trading 4.7 MB of anonymous memory per instance for CPU is a bad deal
under this document's goals — which is exactly why the fix is *not* "switch to glibc".

**Fix.** Keep the musl static build and the `scratch` image; replace the allocator:

```toml
[target.'cfg(target_env = "musl")'.dependencies]
mimalloc = { version = "0.1", default-features = false }
```

```rust
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

`mimalloc` typically recovers most of glibc's throughput at far lower RSS than ptmalloc's
arenas. `jemallocator` is the alternative — better long-run fragmentation behaviour, higher
baseline RSS. Both add ~200–400 KB to the binary, which §7 argues is the cheapest currency
available here.

**Gain:** up to −21 ms CPU per run (−45%) if mimalloc closes the gap fully. **Adopt only if
CPU improves *and* RSS does not regress** — measure both, and measure RSS after a soak, not
at startup, since arena allocators look good cold and worse warm.

**Ordering note:** unlike everything else in Phase 1, this one interacts with Phase 2. F3,
F4 and F11 *remove* allocations rather than making them cheaper, which is strictly better,
and they shrink the pool of work this fix is optimizing. Measure the allocator again after
Phase 2 — the win will be smaller, and that is the desired outcome.

---

### <a id="f9"></a>F9 — SQL pool connects eagerly at startup with a fixed size · S2

**Location:** `src/tools/sql.rs:45-62`

```rust
let pool = AnyPoolOptions::new()
    .max_connections(5)
    .connect(url)
    .await?;
```

Two problems:

1. **`.connect()` blocks startup on database availability.** A container whose Postgres is
   slow to accept connections has its start-up latency bound to the database's, and a
   database that is briefly down turns a rolling restart into a failed one.
2. **`max_connections(5)` is hardcoded.** Multiply by the number of minion containers on a
   node — the whole point of this exercise — and a 60-instance deployment opens 300
   connections to a Postgres whose default `max_connections` is 100. Density is capped by
   the database, not by the agent.

**Fix.** Use `connect_lazy(url)` so the first query establishes the connection, and add
`tools.database_max_connections` (default **2**) plus `tools.database_idle_timeout_secs`
(default 300) so idle instances release their connections. Report pool state in `/readyz`
so the deferred connection failure is still observable.

**Gain:** removes a network round trip and a failure mode from startup; makes DB connection
count a function of configuration rather than of instance count.

---

### <a id="f10"></a>F10 — The trace ring is allocated whether or not it is used · S2

**Location:** `src/monitor/trace.rs:31-40`, `src/monitor/trace.rs:124-136`

`DEFAULT_BUFFER = 500` events, `MAX_DETAIL_BYTES = 8 KB` each, plus a broadcast channel of
capacity 1024. Worst case ~4 MB of retained detail per process, and the A/B in F3 measured
**3.6 MB** actually resident after 20 runs.

The design is sound — bounded, lossy, clipped. The default is simply too large for a
density-first deployment where the console is a break-glass tool.

**Fix.** Reduce `DEFAULT_BUFFER` to 100 (already overridable via
`observability.trace_buffer`) and `MAX_DETAIL_BYTES` to 2 KB — the latter is a `const`
today, so make it configurable in the same change. Better: allocate the ring lazily on the first
subscriber and drop it when the last one disconnects, so an unwatched process holds nothing.
Combined with F3's `wants_detail()` gate this makes the console genuinely zero-cost until
someone opens it.

**Gain:** −3.0 to −3.6 MB anonymous RSS per instance in the default configuration.

---

### <a id="f11"></a>F11 — Every tool payload is retained twice · S3

**Location:** `src/llm/loop.rs:806`

```rust
progress.tool_calls.push(ToolCallRecord {
    result: payload.clone(),   // copy #1: the transcript
    ...
});
history.push(Message::tool_result(id, payload));   // copy #2: the conversation
```

At the defaults (`max_transcript_calls = 100`, `max_tool_result_bytes = 8 KB`) the
transcript alone can hold 800 KB, duplicating bytes the history already holds. With F2
landed this is multiplied by every in-flight run.

**Fix.** Prefer the second of these:

1. Store `Arc<str>` in `ToolCallRecord::result` and hand the same `Arc` to the history.
   *Caveat:* `AgentRun` derives `Serialize`/`Deserialize`, and serde only handles `Arc`
   behind its `rc` feature — which must then be enabled crate-wide. Check that before
   committing to this route.
2. **Have the transcript hold a clipped preview** (first ~512 bytes). The transcript is a
   diagnostic surface returned in the response envelope, not context the model reads; the
   full payload is already in the history where it matters. No serde caveat, smaller
   envelopes on the wire, and it bounds the transcript at 25–50 KB instead of 800 KB.

---

### <a id="f12"></a>F12 — `Vec::remove(0)` on the transcript · S3

**Location:** `src/llm/loop.rs:799`

```rust
if progress.tool_calls.len() >= self.limits.max_transcript_calls {
    progress.tool_calls.remove(0);
```

Shifts up to 100 `ToolCallRecord`s (each holding a `String` and a `serde_json::Value`) on
every tool call past the cap. Small in absolute terms, but it is a memmove in the hot loop
and the fix is mechanical: `VecDeque` + `pop_front()`, with `AgentRun::tool_calls` exposed
as a `Vec` via `into()` at the end of the run.

---

### <a id="f13"></a>F13 — Async mutex taken twice per completion · S3

**Location:** `src/llm/resilient.rs:58`, `:99-113`, `:116-126`

```rust
open_until: Mutex<Option<Instant>>,   // tokio::sync::Mutex
```

`admit()` locks it before every completion and `record_success()` locks it after every
completion. The breaker is shared per endpoint across all workers, so with F2 landed this
becomes a serialization point that every in-flight run passes through twice per turn — to
read an `Option<Instant>` that is `None` in the overwhelmingly common case.

**Fix.** Represent `open_until` as an `AtomicU64` (milliseconds against a process-start
`Instant`, `0` = closed). `admit` becomes a relaxed load and a compare; `record_success`
becomes a store. The breaker's whole state then fits in two atomics and needs no `.await`.

---

### <a id="f14"></a>F14 — Default 2 MB thread stacks · S3

**Location:** `src/main.rs:109-117`

Measured: 2 worker threads → 19.5 MB VmSize; 8 worker threads → 32.1 MB VmSize. That is
~2 MB of reserved address space per thread, of which only a few KB is ever touched.

RSS is barely affected, so this does not move the density needle on Linux with
overcommit — but it does matter under strict `vm.overcommit_memory=2`, inside VMs with
tight address-space accounting, and for anyone reading `VmSize` as "memory used".

**Fix.** `builder.thread_stack_size(512 * 1024)` — comfortable for this workload, which has
no deep recursion — and cap `max_blocking_threads` explicitly for the same reason.

---

### <a id="f15"></a>F15 — No benchmarks and no performance regression tests · S2

382 tests across 30 files, and not one of them would fail if any finding in this document
regressed. Every fix here is reversible by a well-meaning refactor.

**This is the finding that protects all the others, and it is Phase 0.**

### <a id="f17"></a>F17 — The stack ships a Kafka broker that costs 215× the agent it serves · S1

**Location:** `docker-compose.yml:4-28`

**Evidence.** Measured on this host, all containers idle, no message backlog:

```
minion-minion-1     cgroup 3.66 MB    VmRSS  10.2 MB    RssAnon   2.2 MB
minion-kafka-1      cgroup  787 MB    VmRSS 812.7 MB    RssAnon 785.4 MB
minion-test-kafka-1 cgroup  702 MB    VmRSS 729.2 MB    RssAnon 702.1 MB
```

The cause is one JVM flag pair inherited from `apache/kafka:3.7.2`:

```
-Xmx1G -Xms1G
```

`-Xms1G` commits the heap up front; equal `-Xms`/`-Xmx` means it is never released. The
broker's RSS is independent of whether any message was ever produced.

**This is a packaging change, not an architecture change.** §2.9 traces the job flow and
finds Kafka nowhere inside it: the internal queue is a `tokio::sync::mpsc` channel, the
concurrency bound is an in-process `Semaphore`, and team delegation re-enters through the
same `submit()`. Removing the broker from the deployment therefore requires **no**
replacement queue, no new transport and no change to `Worker::run`. Read §2.9 before
estimating this work; it is far smaller than the memory figure suggests.

**Why it outranks everything else in the document.** F1 saves 77 MB on the agent. This
saves 787 MB per stack, and it is a deletion rather than a change. The document was written
about the process; §2.8 measured the deployment, and the deployment is 97.5% broker.

**The fix.** Remove the `kafka` service. Minion already supports an external bus completely
— this is a defaults-and-docs change, not a feature:

- `KafkaConfig::brokers` (`src/config.rs:96-97`) is an ordinary `bootstrap.servers` string,
  settable as `MINION_KAFKA__BROKERS`. Nothing binds it to the compose network.
- `KafkaConfig::extra` (`src/config.rs:116-118`) passes arbitrary librdkafka properties
  through verbatim to `ClientConfig` (`src/triggers/kafka.rs:118-120`), which is where the
  F1 density properties and the F18 security properties both go.
- `MINION_KAFKA__ENABLED` already defaults to `false` (`#[serde(default)]`). Only
  `docker-compose.yml:63` forces it on.

So the deliverables are:

1. Delete the `kafka` service and the `depends_on: kafka` edge.
2. Move it to `docker-compose.broker.yml` as an **opt-in overlay** for people who genuinely
   want a throwaway local broker — with `KAFKA_HEAP_OPTS: "-Xmx512m -Xms128m"`, so even the
   opt-in path does not repeat the mistake.
3. Flip the compose defaults: `MINION_KAFKA__ENABLED: "${MINION_KAFKA__ENABLED:-false}"`,
   `MINION_KAFKA__BROKERS: "${MINION_KAFKA__BROKERS:-}"`.
4. README: how to point at an external bus, and how to run with no Docker at all (see
   step 1B.10).

**Blocked by [F18](#f18)** for any external broker that is not plaintext — which is all of
the managed ones.

**Tests.**

- `compose_default_up_starts_one_service` — parse `docker-compose.yml`, assert exactly one
  service and no bundled broker.
- `kafka_trigger_refuses_empty_brokers` — `kafka.enabled = true` with empty `brokers` must
  fail `check` with an actionable message, not bind to `localhost:9092` by accident.
- `bench_stack_footprint` — sum cgroup `memory.current` across the compose project; assert
  the budget in §5.

---

### <a id="f18"></a>F18 — The binary cannot connect to a secured external broker · S1

**Location:** `Cargo.toml`, the `rdkafka` feature list

```toml
rdkafka = { version = "0.39", default-features = false, features = [
    "tokio",
    "libz",
] }
# SSL/SASL are deliberately OFF: no libsasl2 dependency, smaller static build.
```

That comment is correct about the build and wrong about the deployment, the moment the
broker stops being a container on the same compose network. **Every managed Kafka — MSK,
Confluent Cloud, Redpanda Cloud, Aiven, and any sane self-hosted broker — requires
`SASL_SSL`.** Without the `ssl` and `sasl` features compiled in, librdkafka rejects
`security.protocol=SASL_SSL` at client-construction time, so `extra` cannot rescue it:
this is a build-time capability, not a configuration one.

The practical consequence: today "subscribe to an external Kafka bus" means "subscribe to a
plaintext broker on a trusted network". That is a fine posture for a compose network and an
unacceptable one for the internet, which is exactly the move F17 proposes.

**The fix.**

```toml
features = ["tokio", "libz", "ssl-vendored", "sasl"]
```

`ssl-vendored` builds OpenSSL from source and links it statically, which is what preserves
the `scratch` runtime stage and lets the Dockerfile's no-`NEEDED` assertion
(`Dockerfile:86-98`) keep passing. A non-vendored `ssl` feature would link `libssl`
dynamically and **break the `scratch` image at runtime rather than at build time** — the
precise failure mode that assertion exists to prevent. Verify it, do not assume it.

**Costs, stated honestly (projected — measure in step 1B.4):**

- A *third* crypto stack in the binary. [F6](#f6) already found `aws-lc-rs` **and** `ring`
  both linked; OpenSSL makes three. Sequence F18 with F6 so the net is one added, one
  removed.
- Several MB of `.text`, against the §5 ceiling of 20 MB.
- More build time on top of the 18–24 minute link in §2.7. librdkafka and `aws-lc-sys` are
  already the two large C builds; this adds a third.

**Configuration surface — no new code required:**

```toml
[kafka.extra]
"security.protocol" = "SASL_SSL"
"sasl.mechanisms"   = "SCRAM-SHA-512"
"sasl.username"     = "minion"
"sasl.password"     = "..."
```

**One guard rail to add with it.** `KafkaConfig` derives both `Debug` and `Serialize`
(`src/config.rs:93`), and `extra` is a plain `BTreeMap<String, String>`. `minion check`
does not print it today (`src/main.rs:174-190`), so nothing leaks *now* — but the moment
credentials can live in `extra`, any future config dump, `{config:?}` line, or console
payload becomes a credential disclosure. Add the redaction before the credentials, not
after.

**Tests.**

- `kafka_client_accepts_sasl_ssl_properties` — construct the client with `SASL_SSL` in
  `extra`; today this fails at `ClientConfig::create`.
- `kafka_credentials_are_redacted_in_config_rendering` — assert `sasl.password` never
  appears in `Debug`, `Serialize`, or `check` output.
- The Dockerfile's existing `readelf -d | grep NEEDED` check is the acceptance test for the
  static build; it must still pass.

---

### <a id="f19"></a>F19 — An optional capability is a mandatory dependency · S1

**Location:** `Cargo.toml`; `src/triggers/kafka.rs`, `src/tools/kafka.rs`, `src/config.rs`

§2.9 established that Kafka is an edge capability, not internal plumbing. The build does not
know that. `rdkafka` is an unconditional dependency, so **every** minion — the CLI one-shot,
the REST-only service, the cron worker — compiles, links and ships the whole librdkafka C
library for a trigger it will never start.

This is the single mismatch between the architecture and the artifact, and fixing it is what
makes "Kafka is optional" true in the build rather than only in the control flow.

**The seam is already cut.** `rdkafka` appears in exactly three files, and
`src/tools/kafka.rs:43` already defines the abstraction the gate needs:

```rust
pub trait EventPublisher: Send + Sync {
    async fn publish(&self, topic: &str, key: Option<&str>, payload: &str) -> Result<(), KafkaToolError>;
    async fn flush(&self, timeout: Duration) -> Result<(), KafkaToolError> { Ok(()) }
}
```

`RdKafkaPublisher` (`:62`) is one implementation and `RecordingPublisher` (`:210`) is the
test one. `runtime.rs:127-131` already handles the producer being absent. Feature-gating is
therefore mechanical — no refactor, no new abstraction.

**The fix.** A `kafka` cargo feature, **off by default**. The feature is *the Kafka
connector as a whole* — both halves of it, because half a connector is not a capability:

| Half | What it is | Gated |
|---|---|---|
| **subscribe** | `triggers::kafka` — consume a remote topic as a trigger | yes |
| **publish** | `RdKafkaPublisher` + `KafkaTool` (`kafka_publish`) — the agent-callable side | yes |
| **read** | `kafka_read` / `kafka_ack` ([F22](#f22)) — the agent-callable subscribe | yes |

| Gated | Not gated |
|---|---|
| the `rdkafka` dependency and its C build | `EventPublisher` — the trait is the seam |
| `mod kafka` under `triggers` (subscribe) | `RecordingPublisher` and every test that uses it |
| `RdKafkaPublisher`, `KafkaTool`, `KafkaReadTool` | `StdoutPublisher` (F21) — the default sink |
| the `--kafka` flag (`src/main.rs:243`) | `KafkaConfig` — config parses either way |

Three design points that matter more than the mechanics:

- **`KafkaTool` is gated with the rest of the connector.** It takes an
  `Arc<dyn EventPublisher>` (`src/tools/kafka.rs:127`), so leaving it ungated would compile —
  and would register a `kafka_publish` tool backed by the F21 stdout sink on a binary with no
  Kafka in it. The agent would be told it can publish to a topic and would silently write to
  a log instead. Gate the tool; keep its topic-policy tests, which exercise `check_topic`
  against `RecordingPublisher` and need no broker either way.

- **`--kafka` on a build without the feature must fail loudly**, naming the feature.
  `src/main.rs:243` currently ORs the flag into config; a silent no-op here would be worse
  than the dependency, because an operator would believe a consumer was running.
- **`KafkaConfig` stays ungated.** Config that fails to parse on a REST-only binary would
  break shared TOML across a fleet. Parse it, ignore it, warn once if `enabled = true` on a
  binary that cannot honour it.

**Default off, not default on.** An earlier draft of this finding proposed default-on for
compatibility. That is the wrong call given §2.9: a capability that most deployments do not
use should not be the one you pay for by default, and the plan already changes the compose
defaults (F17) and the README (1B.10) in the same phase. Ship the feature off, and let the
deployments that want a bus opt in — which is the same posture minion already takes for the
trigger itself (`enabled: #[serde(default)]` = false).

**Gain.** librdkafka is one of the two large C builds inside the 18–24 minute link measured
in §2.7; `aws-lc-sys` is the other and [F6](#f6) removes it. A default build drops both.
Binary size and build time only — **no RSS change at runtime**, because an unstarted trigger
already costs nothing. It is S1 not for bytes but because it is the finding that makes the
architecture and the artifact agree.

Size and build-time deltas are **projected, not measured** — step 1B.9 measures them.

**Tests.**

- `cargo build` (no features) succeeds and produces a working `serve --api`.
- `cargo build --features kafka` still passes the whole existing suite.
- `serve --kafka` without the feature exits non-zero, naming `--features kafka`.
- `kafka_config_parses_without_the_feature` — shared TOML stays portable.
- `bench_binary_size` records both variants, so the delta is tracked rather than claimed.

---

### <a id="f20"></a>F20 — The deployment unit is sized for the bundled stack · S2

**Location:** `docker-compose.yml:42-89`

Four things follow from assuming the broker is co-located, and all of them should change
with [F17](#f17):

| Today | Cost | Change to |
|---|---|---|
| `memory: 512M` (`:79`) | scheduler packs 8/GB against a process that needs 11 MB tuned | **64 MB request / 128 MB limit** |
| two published ports (`:82-83`) | two `docker-proxy` processes, ~4.2 MB each = **8.4 MB**, more than double the 3.5 MB container | publish the API port only; `expose` health inside the network |
| `depends_on: kafka, postgres` (`:44-48`) | the whole stack must come up to run an agent that needs neither for REST work | drop both; `sql_query` degrades cleanly when `database_url` is empty |
| `MINION_KAFKA__ENABLED: "true"` (`:63`) | every default deployment starts a consumer | `${MINION_KAFKA__ENABLED:-false}` |

**What is *not* worth attacking.** The image itself is already near-minimal: `scratch`, no
shell, no libc, 12.8 MB exported filesystem, uid 65534. The remaining lever on image size is
the binary — [F7](#f7), [F6](#f6), [F19](#f19) — not the packaging. Do not spend time on the
Dockerfile's runtime stage; spend it on what the binary links.

**Target:** `docker compose up` starts **one** container, holding one process, under a
128 MB limit, with one published port.

**Tests.**

- `compose_memory_limit_matches_budget` — assert the limit equals the §5 figure, so the
  budget and the manifest cannot drift.
- `compose_publishes_one_port`.
- `rest_only_deployment_needs_no_broker_or_database` — boot with neither configured; assert
  `check` passes and `/execute` works.

### <a id="f21"></a>F21 — Two egress paths have no sink without a broker · S2

**Location:** `src/triggers/cron.rs:53`, `src/main.rs:296-311`

Making Kafka optional exposes an asymmetry that the bundled broker was hiding. Of the five
Kafka sites in §2.9, ingress and the `kafka_publish` tool degrade cleanly when there is no
broker — the trigger does not start, the tool is not registered. Three egress sites do not:

| Site | Without a broker | Acceptable? |
|---|---|---|
| `triggers/kafka.rs:90` — run envelope | trigger is off, so nothing to publish | yes, vacuous |
| `triggers/cron.rs:53` — cron run envelope | **result is logged and discarded** | **no** |
| `main.rs:296-311` — heartbeat | **heartbeat is log-only** | **no** |

A cron-triggered agent with no broker produces work that goes nowhere machine-readable. The
run happened, the envelope was built, and the only record is a log line. That is a real
functional gap, not a footprint one — and it is the one thing in this addendum that argues
for *code* rather than defaults.

**The fix.** `EventPublisher` is already the right abstraction (`src/tools/kafka.rs:43`) and
already has a non-Kafka implementation in the test module. Promote the concept: give the
egress path a sink that exists without a broker.

- `StdoutPublisher` — writes the envelope as one JSON line to stdout. This is the correct
  default for a container: the orchestrator's log pipeline is already collecting it, and it
  costs nothing. Make it the fallback when `kafka` is off.
- `WebhookPublisher` — `POST`s the envelope to a configured URL, reusing the shared
  `reqwest::Client` that [F5](#f5) introduces. This is the option most deployments actually
  want in place of a broker, and F5 must land first or it adds another client and root store.

Neither changes the run path. Both are `impl EventPublisher`, selected once at startup in
`runtime.rs:123-131`.

**Config shape:**

```toml
[observability]
sink = "stdout"            # "stdout" | "webhook" | "kafka" | "none"
# sink_url = "https://collector.internal/agent-runs"
```

**Sequencing.** F21 should land **with** F19, not after it. Shipping a default-off Kafka
feature before there is a non-Kafka sink turns a default build's cron results into log noise
— trading a footprint problem for a correctness one, which is a bad trade at any size.

**Tests.**

- `cron_result_reaches_a_sink_without_kafka` — the test that fails today.
- `heartbeat_publishes_to_stdout_sink`.
- `stdout_sink_emits_one_json_line_per_run` — no pretty-printing; see [F3](#f3) for why that
  distinction is not pedantic here.
- `webhook_sink_reuses_the_shared_http_client` — guards the F5 regression.

### <a id="f22"></a>F22 — `kafka_read` / `kafka_ack`: the subscribe half as an agent tool · new capability

**Location:** new — `src/tools/kafka.rs`, inside the `kafka` feature from [F19](#f19)

Not an optimization finding. This is a capability the other findings must not make
impossible, specified here because three of its constraints are footprint constraints and
one is a hard limit of the existing tool contract.

#### The constraint that shapes the design

```rust
async fn invoke(&self, arguments: serde_json::Value) -> Result<String>;   // registry.rs:29
async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error>;  // PortableTool
```

**A tool call carries no run identity, no worker identity and no cancellation token.** The
registry looks a tool up by name and invokes it with JSON (`registry.rs:195-207`); tools are
registered once and shared across every worker by `Arc` (`registry.rs:143-157`). Three
consequences follow, and they are not negotiable without changing the tool contract:

1. **Offsets cannot be committed on run completion** — the tool cannot know which run it is
   serving, or whether that run later succeeded. Any design that says "commit when the run
   finishes" requires threading a run context through `DynTool::invoke`, which is a much
   larger change than the tool itself.
2. **The consumer pool is process-global**, not per-worker. Two workers reading the same
   topic share one consumer and therefore split the messages between them.
3. **A blocking poll cannot be cancelled by preemption.** `ControlCommand::Preempt` takes
   effect at the run's next turn boundary (`src/worker.rs:12-16`), so a tool blocked for
   `wait_ms` holds the run for that long regardless.

#### Shape: bounded pull with explicit ack, never a stream

A tool call returns a value; it cannot push. So the tool is a **bounded pull** the model
repeats, not a subscription:

```
kafka_read(topic, max_messages?, wait_ms?)  -> { messages: [...], cursor, truncated, lag }
kafka_ack(topic, cursor)                    -> { committed: true, offset }
```

`kafka_read` never commits. It returns an opaque `cursor` (the topic-partition-offset list
for the batch it just handed over), and `kafka_ack` commits it. This is the only
at-least-once design available given constraint 1, and it has the property that a model
which forgets to ack re-reads rather than loses.

**Guard against the model forgetting.** An unacked cursor would otherwise redeliver forever.
Auto-ack the previous batch when the same topic is read again by the same consumer, and say
so in the tool description. Forgetting then costs one duplicate batch, not an infinite loop.

#### The four footprint constraints

| Constraint | Why | Enforcement |
|---|---|---|
| **[F1](#f1) applies per pooled consumer** | each consumer's fetch queue defaults to 64 MB/partition; a model that reads four topics allocates four of them | apply the five density properties to every tool consumer, before `extra`, exactly as step 1.1 does for the trigger |
| **The pool must be capped** | otherwise the model chooses minion's memory ceiling by choosing how many topics to name | `max_consumers` (default 2); LRU-evict, and evict on idle timeout |
| **Messages must be capped twice** | `max_tool_result_bytes` truncates the tool result at `loop.rs:790` — silently, after the memory was already spent | cap `max_messages` (default 10) *and* total bytes below the limit; return `truncated: true` rather than letting the loop cut the JSON |
| **`wait_ms` must stay under the tool deadline** | `tool_timeout` defaults to 60 s (`loop.rs:376`); a longer poll is killed mid-fetch | clamp `wait_ms` to `min(configured, tool_timeout/2)`; default 1000 ms |

#### Two correctness constraints

- **A separate consumer group.** The tool must not join `kafka.group_id`. Sharing the
  trigger's group makes the tool and the trigger steal partitions from each other on every
  rebalance. Use `"{group_id}-tool"` by default, configurable.
- **An ingress topic allowlist.** `KafkaTool` already gates egress with `allowed_topics`
  (`src/tools/kafka.rs:141-151`). Read needs the same guard, separately configured — the set
  of topics an agent may *read* is rarely the set it may *write*. A prompt-injected topic
  name must not be able to reach an arbitrary topic.

#### Config

```toml
[kafka.subscribe]
enabled          = false
allowed_topics   = ["orders.events", "alerts.*"]
group_id         = "minion-agent-tool"   # never the trigger's group
max_consumers    = 2
max_messages     = 10
max_bytes        = 4096
default_wait_ms  = 1000
idle_evict_secs  = 300
```

#### Deliberately out of scope for v1

- **Run-scoped offsets.** Correct, and it needs a run context on `DynTool::invoke`. Do it as
  its own change if the ack protocol proves too weak in practice.
- **Per-worker consumers.** Follows from the same contract change. Until then, document that
  two workers reading one topic split it.
- **Long-lived streaming into a run.** Does not fit a ReAct loop; the model would block a
  turn indefinitely. Repeated bounded reads are the shape.

#### Tests

- `kafka_read_respects_topic_allowlist` — a topic outside the list is refused before any
  broker call.
- `kafka_read_caps_messages_and_bytes` — assert the result never reaches
  `truncate_result`; `truncated` is set instead.
- `kafka_read_does_not_commit` / `kafka_ack_commits_the_returned_cursor` — the at-least-once
  contract, against a `RecordingConsumer` with no broker.
- `kafka_read_auto_acks_previous_batch_on_reread`.
- `kafka_tool_uses_a_different_group_than_the_trigger` — guards the rebalance bug.
- `kafka_tool_consumer_pool_is_bounded` — read N+1 topics, assert N consumers.
- `bench_subscribe_tool_rss` — hold `max_consumers` open against a backlogged topic; assert
  the F1 budget holds per consumer, not just for the trigger.
- `kafka_read_wait_is_clamped_below_tool_timeout`.

---

## 5. Target budgets

Enforce these as tests (Phase 0), not as aspirations.

| Metric | Today | Target | Enforced by |
|---|---|---|---|
| Idle RSS (API only) | 7.2 MB | **≤ 7.5 MB** | `bench_idle_rss` |
| RSS (Kafka, backlogged topic, serial) | 87.7 MB | **≤ 16 MB** | `bench_kafka_rss` |
| RSS at 8 concurrent runs | 9.7 MB (REST) | **≤ 32 MB** | `bench_concurrent_rss` |
| Cost per worker replica | 250 KB | **≤ 512 KB** | `replica_memory_cost_stays_under_budget` |
| CPU per run (9 turns, musl) | 47.5 ms | **≤ 20 ms** | `bench_turn_cpu` |
| CPU per LLM turn, 40-msg history | ~6.4 ms | **≤ 3.0 ms** | `bench_turn_cpu` |
| CPU growth, turn 3 → turn 17 | +59% per call | **≤ +15% per call** | `bench_turn_cpu_scaling` |
| Process init → ready | 18 ms | **≤ 8 ms** | `bench_startup` |
| `open()` syscalls at startup | 750 | **≤ 50** | `bench_startup_syscalls` |
| Throughput, REST, 8 replicas | 12.35 runs/s (harness-limited) | **re-measure, then set** | `bench_throughput` |
| Throughput, Kafka, 8 replicas | 2.00 runs/s | **≥ 10 runs/s** | `kafka_throughput_scales_with_replicas` |
| Binary `.text` | 12.17 MB | **≤ 20 MB** (rises with `opt-level=3`; F6 claws back) | `bench_binary_size` |
| Container memory limit | 512 MB | **64 MB request / 128 MB limit** | compose + chart |
| **Stack memory per deployment** | **808 MB** containers + 44 MB Docker overhead | **≤ 40 MB** total, external bus | `bench_stack_footprint` |
| Containers started by a default `up` | 3 | **1** | `compose_default_up_starts_one_service` |
| Published ports per instance | 2 (8.4 MB of `docker-proxy`) | **1** | `compose_publishes_one_port` |
| Connect to a `SASL_SSL` broker | **impossible** | supported | `kafka_client_accepts_sasl_ssl_properties` |

**Density outcome on a 4 GB node.**

| | Actual RSS | Instances by RSS | Configured limit | Instances by limit |
|---|---|---|---|---|
| Today | 88 MB | 45 | 512 MB | **8** |
| After Phase 1 | 11 MB | 372 | 128 MB | **31** |
| After Phase 3 (8 concurrent runs) | ~20 MB | 204 | 128 MB | **31** |

**The same table, counting the stack rather than the process.** A 4 GB node running the
compose file as shipped fits **four** deployments, because each one brings a 787 MB broker:

| | Per-deployment RSS | Deployments on a 4 GB node |
|---|---|---|
| Compose as shipped (broker + postgres + agent) | 808 MB + 44 MB overhead | **4** |
| After [F17](#f17) — external bus, agent only | 3.5 MB + 16 MB Docker overhead | **~200** |

Phase 1 raises density 5×. Phase 1B raises it 50×. Both are worth doing, and the second one
is a smaller diff than the first.

The limit, not the process, is what the scheduler packs against — which is why lowering the
compose/chart limit is listed as a deliverable (step 1.6) and not left as an afterthought.
Phase 3 spends some of the memory Phase 1 freed, and buys 6× the work per instance with it:
after Phase 3 a single instance does what six do today, inside a quarter of the limit.


### 5.1 Recommended cluster configuration (available today, before any code changes)

Everything below is settable now, on the current binary. It captures the configurable half
of Phase 1 — roughly the 88 MB → 11 MB win and the 6× REST throughput — without waiting for
a release.

```toml
# minion.toml — density-first profile

[runtime]
worker_threads      = 2      # not per-core; a run is I/O-bound
max_blocking_threads = 2
max_concurrent_runs = 8      # must be <= total replicas below, or it does nothing
max_history_messages = 24    # 40 is generous; every message is re-sent every turn
max_tool_result_bytes = 4096
max_transcript_calls = 25

[observability]
console_enabled = false      # -15% CPU, -3.6 MB; turn on per-instance to debug
trace_buffer    = 100

[[workers]]
name     = "w"
role     = "worker"
replicas = 8                 # THE concurrency knob. ~250 KB each. Match max_concurrent_runs.

[kafka.extra]                # the single highest-value block in this file
"queued.max.messages.kbytes" = "2048"      # default 65536 == 64 MB per partition
"queued.min.messages"        = "200"       # default 100000
"fetch.message.max.bytes"    = "262144"
"fetch.max.bytes"            = "2097152"
"receive.message.max.bytes"  = "4194304"
"statistics.interval.ms"     = "0"
```

```yaml
# kubernetes
resources:
  requests: {memory: "32Mi", cpu: "100m"}
  limits:   {memory: "128Mi", cpu: "1"}
```

**Caveats, stated plainly:**

- `max_concurrent_runs = 8` with `replicas = 8` **will not help the Kafka trigger** until
  [F2](#f2) lands — that path stays at one run at a time. It helps `POST /execute` today.
- The `[kafka.extra]` block helps every path immediately and is the one thing to copy if
  you copy nothing else.
- The profile above still assumes a broker. If the bus is external and secured, the
  `[kafka.extra]` block also needs the `SASL_SSL` properties from [F18](#f18) — which the
  current binary cannot honour until the `ssl-vendored`/`sasl` features are compiled in.
  Check that before planning a migration off the bundled broker.
- Memory scales with in-flight runs: 8 concurrent runs × `max_history_messages` ×
  `max_tool_result_bytes`. The values above bound that at roughly 8 × 24 × 4 KB ≈ 800 KB of
  history, which is why a 128 Mi limit is comfortable rather than tight.
- Lower `max_history_messages` trades context for memory. 24 keeps roughly a dozen
  tool-call/result exchanges; below ~12 the agent starts forgetting its own recent work.

---

## 6. Phased TDD plan

The rule for every phase: **write the failing test first, record the number it produces,
then fix, then assert the new number.** Where a target is a measurement rather than a
behaviour, the test asserts a threshold with the measured baseline in a comment, so a future
reader can see both what it is and where it came from.

### Phase 0 — Make performance testable *(prerequisite for everything)*

Nothing in Phases 1–5 may merge before this is in place.

**0.1 Benchmark harness.** Add `criterion` (or `divan`) as a dev-dependency and a `benches/`
directory. Benchmarks drive `ReactLoop` through `ScriptedBrain` — no network, deterministic:

- `bench_turn_cpu` — one turn against a fixed 40-message history with 8 KB tool results.
- `bench_turn_cpu_scaling` — same run at 3, 9, 17, 33 turns; asserts per-turn cost is
  within 15% across the range. *This is the O(n²) regression test.*
- `bench_compact_history` — compaction at the 40-message boundary.
- `bench_trace_publish` — publish with 0 subscribers vs 1 subscriber. *Guards F3.*
- `bench_registry_dispatch` — `ToolRegistry::invoke` policy check + lookup.

**0.2 Footprint harness.** `tests/footprint.rs`, `#[ignore]`d by default and run in CI on a
`perf` job, spawning the release binary and reading `/proc/<child>/status`:

- `idle_rss_stays_under_budget`
- `kafka_consumer_rss_stays_under_budget` — requires a broker fixture with a seeded backlog;
  this is the test that would have caught F1.
- `startup_completes_within_budget`
- `startup_opens_few_files` — counts `open()` via `strace -c -f -e trace=open,openat`;
  guards F5 and the webpki-roots decision.
- `binary_text_section_within_budget` — reads `size` on the built artifact.

**0.3 Load harness.** Promote the throwaway fake-provider script used in this analysis
(§9.2) into `tests/support/fake_provider.rs` — an in-process axum server serving
OpenAI-compatible `/chat/completions`, with a configurable tool-turn count and payload size.
It must be **fast enough not to be the bottleneck**: the Python stub used here capped at
114 req/s and silently became the ceiling in the 8-replica measurement. Assert the stub's
own throughput in a self-test so a future reader is never misled by it.

**Exit criterion:** every number in §2 is reproducible by `cargo bench` / `cargo test
--ignored -- --test-threads=1`, and CI records them per commit.

---

### Phase 1 — Config and build wins *(no behaviour change, largest payoff)*

| Step | Finding | Test first | Then |
|---|---|---|---|
| 1.1 | F1 | `kafka_consumer_rss_stays_under_budget` fails at ~88 MB | set the five properties before `extra`; assert ≤ 16 MB |
| 1.2 | F1 | `operator_extra_overrides_density_defaults` | assert a user-set `queued.min.messages` survives |
| 1.3 | F7 | `bench_turn_cpu` records ~30 ms at `opt-level="z"` | set `opt-level = 3` (**measured −30% CPU**); optionally compare `"s"`; `strip = "debuginfo"` |
| 1.4 | F10 | `idle_rss_stays_under_budget` at 7.5 MB with console on | `DEFAULT_BUFFER=100`, `MAX_DETAIL_BYTES=2048` |
| 1.5 | F14 | `startup_thread_vsize_within_budget` | `thread_stack_size(512 KB)` |
| 1.6 | — | — | drop compose `memory: 512M` → `128M`; the tests now hold the line |
| 1.7 | F8 | `bench_turn_cpu` on musl records ~47 ms | add `mimalloc` for `target_env="musl"`; adopt only if CPU drops **and** `idle_rss` + `soak_10k_runs` hold |
| 1.8 | F16 | `throughput_scales_with_offered_concurrency` fails at 2.05 runs/s | default `replicas` to `max_concurrent_runs`, or warn loudly when replicas cannot reach it |
| 1.9 | F16 | `replica_memory_cost_stays_under_budget` | assert 8 replicas add < 4 MB (measured: 1.96 MB); document replicas as the unit of concurrency |

Phase 1 is config-level, low-risk, and captures the three biggest wins in the document (F1,
F8, F16). Step 1.7 is the only one that needs a judgement call rather than a threshold — see
the adoption criteria in [F8](#f8).

---

### Phase 1B — Make Kafka an opt-in capability *(the largest absolute RAM win)*

Runs alongside Phase 1 and shares none of its files. §2.9 is the premise: Kafka is already an
edge capability and nothing internal depends on it, so this phase changes the **build, the
defaults and the docs** — plus one genuine code gap (F21). There is no queue to replace and
`Worker::run` is not touched.

| Step | Finding | Test first | Then |
|---|---|---|---|
| 1B.1 | F21 | `cron_result_reaches_a_sink_without_kafka` fails — the result is logged and dropped | add `StdoutPublisher` as `impl EventPublisher`; make it the default sink |
| 1B.2 | F19 | `cargo build` (no features) fails to compile | feature-gate `rdkafka`, `triggers::kafka`, `RdKafkaPublisher`, `--kafka`; keep `EventPublisher`, `KafkaTool`, `KafkaConfig` ungated |
| 1B.3 | F19 | `serve --kafka` on a default build silently no-ops | make it exit non-zero naming `--features kafka` |
| 1B.4 | F18 | `kafka_client_accepts_sasl_ssl_properties` fails at `ClientConfig::create` | add `ssl-vendored` + `sasl` **inside the `kafka` feature**; re-run the Dockerfile no-`NEEDED` assertion |
| 1B.5 | F18 | `kafka_credentials_are_redacted_in_config_rendering` | redact `sasl.password`/`sasl.username` before credentials can appear there |
| 1B.6 | F17 | `compose_default_up_starts_one_service` | delete the `kafka` service; move it to `docker-compose.broker.yml` as an opt-in overlay with `KAFKA_HEAP_OPTS: "-Xmx512m -Xms128m"` |
| 1B.7 | F17 | `kafka_trigger_refuses_empty_brokers` | compose defaults `MINION_KAFKA__ENABLED` to false; empty `brokers` with the trigger on fails `check` loudly |
| 1B.8 | F20 | `compose_memory_limit_matches_budget`, `compose_publishes_one_port` | `memory: 128M`; publish the API port only; drop `depends_on` |
| 1B.9 | F19 | `bench_binary_size` records one variant | record both; the librdkafka delta becomes a tracked number |
| 1B.10 | — | — | README: Kafka as an opt-in capability, running against an external bus, running with no Docker at all |
| 1B.11 | F17 | `bench_stack_footprint` records 808 MB | assert ≤ 40 MB after the above |

**Three ordering constraints, and each one has a failure mode behind it:**

- **1B.1 before 1B.2.** Gating Kafka off by default before a non-Kafka sink exists turns a
  default build's cron results into log noise. That trades a footprint problem for a
  correctness problem, which is a bad trade at any size. F21 first.
- **1B.4 before 1B.6** in any environment whose replacement broker is not plaintext. Deleting
  the bundled broker first leaves the stack with no bus and a binary that cannot reach the
  one it is being pointed at ([F18](#f18)). In a lab with a plaintext broker the order is
  free; in production it is not.
- **F5 before the webhook sink.** The `WebhookPublisher` half of F21 reuses the shared
  `reqwest::Client`. Built before [F5](#f5), it adds another client and another root store —
  re-creating the problem F5 exists to solve. Ship `StdoutPublisher` in Phase 1B and defer
  the webhook to Phase 4.

Phase 1B does not conflict with Phase 3 (concurrent Kafka consumption). F2 is about *how*
messages are consumed once a broker is configured; F17/F19 are about whether one is present
at all. Either order works, though doing 1B first means Phase 3 is written against a
feature-gated module from the start.

---

### Phase 1C — The model-invoked subscribe tool *(new capability; depends on 1B)*

Builds on the `kafka` feature from 1B.2. Do not start before it, or the tool lands in every
binary — the exact problem F19 exists to fix.

| Step | Finding | Test first | Then |
|---|---|---|---|
| 1C.1 | F22 | `kafka_read_respects_topic_allowlist` | ingress `allowed_topics`, checked before any broker call — the prompt-injection guard |
| 1C.2 | F22 | `kafka_tool_uses_a_different_group_than_the_trigger` | separate consumer group; default `"{group_id}-tool"` |
| 1C.3 | F22 | `kafka_read_does_not_commit`, `kafka_ack_commits_the_returned_cursor` | the read/ack protocol against a `RecordingConsumer`, no broker |
| 1C.4 | F22 | `kafka_read_auto_acks_previous_batch_on_reread` | the guard against a model that never acks |
| 1C.5 | F22 | `kafka_read_caps_messages_and_bytes` | self-cap below `max_tool_result_bytes`; return `truncated`, never reach `truncate_result` |
| 1C.6 | F22 | `kafka_read_wait_is_clamped_below_tool_timeout` | clamp `wait_ms`; default 1000 ms |
| 1C.7 | F22 | `kafka_tool_consumer_pool_is_bounded` | LRU pool, `max_consumers = 2`, idle eviction |
| 1C.8 | F1, F22 | `bench_subscribe_tool_rss` — a backlogged topic per pooled consumer | apply the five density properties per consumer; assert the F1 budget holds ×`max_consumers` |

**1C.1 first, and not for tidiness.** The topic name arrives from the model, which means it
arrives from the prompt, which means it can arrive from whatever produced the prompt. The
allowlist is the boundary that makes this tool safe to enable at all; every other step
assumes it is already there.

**1C.8 is the step that connects this phase to the rest of the document.** Every pooled
consumer is another 64 MB of librdkafka fetch buffer at default settings. A subscribe tool
built without F1's properties would hand the model the ability to choose minion's memory
ceiling by naming topics — reintroducing the largest finding in this document through a new
door, and this time under prompt control.

---

### Phase 2 — Remove the wasted work in the hot loop

| Step | Finding | Test first | Then |
|---|---|---|---|
| 2.1 | F3 | `trace_detail_is_not_rendered_without_subscribers` — a `RunTrace` whose renderer closure panics must not panic a run with 0 subscribers | add `wants_detail()`; make `detail` lazy |
| 2.2 | F3 | `console_still_receives_full_request_when_watching` — regression guard: subscribe, run, assert the `llm_request` detail is present and correct | keep the console honest |
| 2.3 | F3 | `bench_turn_cpu` with console enabled ≈ console disabled (±3%) | budget-aware `render_request` |
| 2.4a | F4 | `bench_turn_cpu` records the tool-schema copy | cache the tool-definition clone on `RigBrain` — free, do first |
| 2.4b | F4 | `bench_turn_cpu_scaling` fails at +59% | borrowed messages if rig allows it, else a cached serialized prefix |
| 2.5 | F11 | `tool_payload_is_not_duplicated` — assert the transcript and history share one allocation (`Arc::ptr_eq`) | `Arc<str>` payloads |
| 2.6 | F12 | `bench_transcript_eviction` | `VecDeque` |
| 2.7 | F13 | `bench_breaker_admit` under 8-way contention | atomic breaker |

All existing loop tests (31 in `src/llm/loop.rs`) must pass untouched. If a change requires
editing one, that is a behaviour change and needs review.

---

### Phase 3 — Make the Kafka path concurrent

Smaller and far safer than it looked before measurement: `Worker::run` stays exactly as it
is, and the concurrency defaults were already fixed in Phase 1.8. All that is left is the
trigger — and the offset bookkeeping that concurrency forces.

**3.1 — F2, concurrent Kafka consumption.** Test first, all before any implementation:

- `kafka_consumer_runs_messages_concurrently` — N gated tools; assert N messages are
  in flight simultaneously.
- `kafka_concurrency_is_bounded_by_max_concurrent_runs` — assert never more than the cap.
- `kafka_offsets_commit_only_the_contiguous_prefix` — complete offsets 1, 2, 4 and assert
  the committed offset is 2, not 4. *This is the test that makes the change safe.*
- `kafka_shutdown_drains_in_flight_messages_before_committing`
- `a_message_completing_out_of_order_is_not_lost_on_restart` — kill mid-flight, restart,
  assert redelivery.
- `kafka_throughput_scales_with_replicas` — the acceptance test: ≥ 10 runs/s where the
  serial loop gives 2.00.

Keep `enable.auto.commit = false`. Implement the high-water-mark tracker (option 1 in
[F2](#f2)); a `BTreeSet<i64>` per partition and a "commit the contiguous prefix" helper is
~40 lines and is entirely unit-testable without a broker.

**3.2 — Re-measure.** `bench_kafka_rss` from Phase 1 must still pass: concurrency raises
peak memory by one history per in-flight run, and `max_concurrent_runs` is what bounds it.

### Phase 4 — Dependency and client consolidation

| Step | Finding | Test first | Then |
|---|---|---|---|
| 4.1 | F5 | `startup_opens_few_files` fails at 750 | one shared `reqwest::Client` via `ClientBuilder::http_client()` |
| 4.2 | F5 | `all_models_share_one_connection_pool` | thread the client through `build_resolved` and MCP |
| 4.3 | F6 | `binary_text_section_within_budget`; `tls_handshake_succeeds_against_a_real_endpoint` | drop `rig-core/rustls`, use `reqwest/rustls-no-provider` + `rustls/ring`, install the provider in `main()` |
| 4.4 | F6 | `startup_opens_few_files` ≤ 50 | optional `webpki-roots` feature replacing the platform verifier |
| 4.5 | F9 | `startup_does_not_require_a_reachable_database` | `connect_lazy` + configurable pool size |
| 4.6 | F9 | `readyz_reports_database_unreachable` | keep the deferred failure observable |

4.3 is the step most likely to fail in a way a unit test misses. `tls_handshake_succeeds_
against_a_real_endpoint` must perform an actual handshake, and it must run inside the
container image, not on the host — a missing `CryptoProvider` is a runtime error.

---

### Phase 5 — Re-measure, soak, and the long tail

| Step | Finding | Test first | Then |
|---|---|---|---|
| 5.1 | F8 | re-run `bench_turn_cpu` on musl **after** Phases 2–4 removed allocations | confirm mimalloc is still earning its place; if the gap has closed to <5%, drop it and keep the smaller binary |
| 5.2 | F8 | same, with `jemallocator` | compare fragmentation over a 10,000-run soak |
| 5.3 | — | `soak_10k_runs_holds_rss_flat` | 10k runs, assert RSS drift < 5% |
| 5.4 | — | `soak_10k_runs_holds_rss_flat` with Kafka + team + MCP all enabled | the full-fat configuration, which nothing above exercises together |

The soak tests are worth having regardless of the allocator outcome: they are what proves
the "runs for weeks" claim the code's comments make, and nothing in the current 382-test
suite tests it.

---

## 7. Architecture notes

Five observations that outlive the specific findings.

**The abstractions are right; the defaults are wrong.** `RunLimits`, `ToolPolicy`,
`TraceBus::disabled()`, the bounded mailboxes, the `Arc`-shared skills and tools — this
codebase already thinks carefully about memory, and it mostly succeeds. Of the six S1
findings, three are *defaults*: one inherited from a C library (F1), one from the choice of
libc (F8), and one where minion's own two knobs contradict each other (F16). The remaining
two are an eagerness at a call site that a well-designed sink was ready to decline (F3) and
a single `.await` in a loop (F2). Nothing here needs re-architecting. Prefer fixing defaults
over adding knobs.

**The concurrency exists; the defaults and the Kafka path can't reach it.** `WorkerPool::route`
already load-balances across replicas, replicas already share tools and skills by `Arc`, and
`max_concurrent_runs` already bounds peak memory globally. The mechanism is good and it is
cheap — 250 KB per replica. But the *default* is one replica against a cap of four, and the
*Kafka trigger* awaits each run inline and never offers a second one. The lesson generalizes:
when a system has a concurrency knob, something must test that turning it up actually
changes throughput. Nothing here did, so two paths quietly ignored it.

**The platform deserves the same scrutiny as the code.** The largest findings are not in
`src/` at all: a C library's buffer defaults (F1), a libc's allocator (F8), and a Cargo
feature resolution that quietly links two crypto backends (F6). The Rust here is careful;
the substrate it was dropped onto was taken as given, and none of the 382 existing tests can
see the substrate — they test types, not the process. That is precisely what §5's budgets
and Phase 0's harness are for.

**An optional capability should be optional in the build, not only in the control flow.**
§2.9 traced the job flow expecting to find Kafka load-bearing and found the opposite: the
internal queue is a `tokio::sync::mpsc`, the concurrency bound is a `Semaphore`, and Kafka is
five `Option`-guarded call sites at the process boundary. The architecture was right. The
*artifact* did not reflect it — `rdkafka` compiles into every binary, `docker-compose.yml`
turns the trigger on and supplies a broker, and two egress paths quietly assume a publisher
exists. The general lesson: when something is architecturally optional, check whether it is
also optional in the dependency graph, in the default configuration, and in the failure
behaviour when it is absent. Here it was optional in none of the three, which is how a
787 MB broker ended up looking like a required part of a 3.5 MB agent.

**Binary size is the least valuable of the three metrics.** `.text` is file-backed and
shared across every container from the same image on a node; only ~6.1 MB of the 12.2 MB is
ever paged in, and the hundredth container pays nothing for it. Anonymous memory is what
bounds density. This is why F7 turned out the way it did — `opt-level = 3` buys 30% of CPU for 6.5 MB of
shared, file-backed text — and why F1 (77 MB of *anonymous* librdkafka buffer) outranks every
size finding combined. Optimize `RssAnon`; treat `.text` as nearly free.

---

## 8. Sequencing summary

```
Phase 0  benchmarks + footprint + load harness         ← blocks everything
Phase 1  kafka buffers, mimalloc, replica defaults     ← −77 MB, −45% CPU, 6× REST — config only
Phase 1B kafka as an opt-in feature, stdout sink       ← −787 MB per stack — build + defaults
Phase 1C kafka_read/kafka_ack as model-invoked tools   ← new capability, inside the feature
Phase 2  lazy trace, Arc history, payload sharing      ← −15% CPU, removes O(n²)
Phase 3  concurrent kafka consumption                  ← 6× on the cluster path
Phase 4  shared HTTP client, single crypto backend     ← startup + binary size
Phase 5  re-measure, soak                              ← confirm, then prune
```

**Phase 1 is the whole argument in one sprint:** the Kafka deployment goes from 88 MB to
~11 MB, CPU per run drops by up to 45%, and REST throughput goes up 6× — from a handful of
default values and one `#[global_allocator]` line. Not one of those changes touches the
agent runtime. If nothing else in this document is ever done, do Phase 0 and Phase 1.

**Phase 1B is the whole argument again, one level up.** Phase 1 makes the agent 8× denser;
Phase 1B makes the *deployment* 50× denser, by deleting a service rather than changing one.
If the two compete for a sprint, 1B wins on ratio and on risk.

The reason it is low-risk is §2.9: **there is no internal job queue built on Kafka**, so
none of this touches the runtime. The internal flow is a bounded `tokio::sync::mpsc` per
worker and one `Semaphore`; Kafka is five optional call sites at the process boundary. The
phase has exactly two real hazards, and both fail loudly rather than silently: 1B.1, where
a default build needs a non-Kafka sink before the feature goes off (F21), and 1B.4, where
adding OpenSSL to a statically linked `scratch` image either works or breaks the build.

Phase 3's risk is concentrated entirely in offset-commit correctness, not in the agent
runtime — `Worker::run` is not touched. Write `kafka_offsets_commit_only_the_contiguous_prefix`
before anything else in that phase.

---

## 9. Reproducing the measurements

### 9.1 Memory and startup

```bash
# idle footprint
docker run -d --name m --memory=512m \
  -e MINION_LLM__API_KEY=sk-dummy -e MINION_SERVER__ENABLED=true \
  minion-minion:latest serve --api
pid=$(docker inspect -f '{{.State.Pid}}' m)
grep -E 'VmRSS|RssAnon|VmSize|Threads' /proc/$pid/status
cat /proc/$pid/task/*/comm | sort | uniq -c        # thread attribution

# startup latency: delta between the first and last log timestamps
docker logs m | head -20

# syscall profile (static musl binary runs on the host directly)
strace -c -f ./minion check
```

### 9.2 Throughput and CPU, against a fake provider

A ~40-line Python `ThreadingHTTPServer` serving OpenAI-compatible
`POST /v1/chat/completions`: it counts `assistant` messages carrying `tool_calls` in the
incoming history, replies with another `http_request` tool call while that count is below
`TOOL_TURNS`, and replies with a final text answer once it is reached. A `GET /big`
endpoint returns a fixed-size blob so tool results have realistic mass. This makes run
length and history size exactly controllable, with no network and no API spend.
**Promote it to `tests/support/fake_provider.rs` in Phase 0.3.**

CPU per run is read from `/proc/<pid>/stat` fields 14+15 (utime+stime, in 10 ms ticks)
across a fixed number of `POST /execute` calls — wall clock is useless here because it is
dominated by the fake provider's own latency.

Control for the harness before trusting a result. Two examples from this analysis: the fake
provider sustained 114 req/s standalone while minion was only asking for 22 req/s, which is
what established that the serialization in [F16](#f16) was real and not an artifact of the
rig — and, in the other direction, the 8-replica result of 12.35 runs/s **was** rig-limited
(12.35 × 9 = 111 req/s against that same 114 ceiling), so it is quoted as a floor.

### 9.3 The Kafka finding

```bash
# broker with a seeded backlog
docker run -d --name mk --network host apache/kafka:3.7.2   # + KRaft env, see docker-compose.yml
docker exec mk /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:19092 \
  --create --topic agent.input --partitions 1 --replication-factor 1
# 60,000 × ~1 KB JSON messages
docker exec mk bash -c '/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:19092 --topic agent.input < /tmp/backlog.jsonl'

# then start minion with --kafka against it and sample /proc/<pid>/status for 50s.
# untuned: RSS climbs 9 MB -> 88 MB within 10 seconds and stays there.
# with the five properties in a mounted minion.toml [kafka.extra]: flat at ~11 MB.
```

### 9.4 musl vs glibc

The shipped musl binary is `static-pie` and runs directly on the host, so no container is
needed to compare it against a host `cargo build --release`:

```bash
id=$(docker create minion-minion:latest); docker cp "$id":/minion ./minion-musl; docker rm "$id"
cargo build --release            # gnu, same profile
# run each in turn against the same fake provider, alternating, reading utime+stime
```

Both must be checked for identical work before the CPU numbers mean anything — compare
`turns`, `tool_calls` length and total tool-output bytes in the `/execute` response
envelope, not just `ok: true`.

### 9.5 A/B methodology

Every comparison in this document was run at least twice, alternating variants, on the same
binary and the same workload, with only the one variable changed. The console A/B produced
55.0 / 47.5 / 55.0 / 47.5 ms across four alternating runs — that reproducibility is the
reason it is quoted as a 15% figure rather than a range.

**One conclusion was reversed by measurement, and the reversal is the point.** An earlier
draft of this document recorded F2 as "a worker runs one task at a time" and proposed making
`Worker::run` concurrent — a large, risky change to the control plane. Then the `replicas`
mechanism was actually benchmarked: 8 replicas gave 6× throughput for 1.96 MB, and the real
bottleneck turned out to be a single `.await` in the Kafka trigger. The expensive refactor
was unnecessary. **Benchmark the mechanism that already exists before designing its
replacement** — and note that reading `Worker::run` carefully was what produced the wrong
answer, while running it produced the right one.

One test was **discarded** as invalid and is recorded here so it is not repeated: varying
`max_history_messages` (6 / 20 / 200) at a fixed tool-turn count appeared to show that
aggressive compaction costs 5× more CPU. It does not. Compaction was dropping the
`assistant` tool-call messages that the fake provider counts to decide when to stop, so the
run went to `max_turns=40` instead of finishing in 9 turns. The 212 ms was 40 LLM calls, not
9. A fake provider that decides based on conversation state must be immune to compaction —
fix this in the Phase 0.3 harness by having it count via a header or correlation id instead.

### 9.6 The stack measurement (§2.8, F17)

The process numbers elsewhere in this document come from inside the container. These come
from the host, which is the only place the broker and the Docker overhead are visible:

```bash
# per-container memory as the cgroup accounts it
docker stats --no-stream --format '{{.Name}}\t{{.MemUsage}}'

# the process behind a container, including the file-backed/anon split
pid=$(docker inspect -f '{{.State.Pid}}' minion-kafka-1)
grep -E 'VmRSS|RssAnon|RssFile|Threads' /proc/$pid/status

# the cgroup's own accounting, which is what a memory limit acts on
cid=$(docker inspect -f '{{.Id}}' minion-minion-1)
d=$(find /sys/fs/cgroup -maxdepth 4 -name "*$cid*" -type d)
cat $d/memory.current
grep -E '^(anon|file|kernel_stack|slab|sock) ' $d/memory.stat

# why the broker is large: the JVM was told to commit, not asked what it needed
tr '\0' '\n' < /proc/$pid/cmdline | grep -E 'Xm|MaxRAM'

# Docker's own per-container overhead
shim=$(ps -o ppid= -p $pid | tr -d ' '); ps -o pid,rss,comm -p $shim
ps -eo rss,comm --sort=-rss | grep -E 'dockerd|containerd|docker-proxy'
```

Two traps worth naming, because both make minion look better than it is:

- **`docker stats` is not RSS.** It reports `memory.current` minus inactive file pages —
  3.48 MiB where the process shows 10.2 MB VmRSS. Neither is wrong; they answer different
  questions. Use the cgroup figure when reasoning about limits and packing, `RssAnon` when
  reasoning about what a second instance actually costs.
- **`RssFile` is shared.** 7.9 MB of minion's 10.2 MB is binary text, faulted in from the
  image and shared by every container running it. Counting it per instance overstates the
  marginal cost by 4×; ignoring it understates the first instance. `RssAnon` (2.2 MB) is
  the number that scales.


---

## 10. Implementation record

Worked 2026-08-16 against commit `5ba3524` + the working tree described above.
Test count went from **407** to **454** (`--features kafka`; 418 on a default
build, the difference being the Kafka connector's own tests).

### 10.1 Measured outcome

All figures re-measured 2026-08-16 on the same host, quiet, after the work. The
"before" column is §2 of this document.

| | Before | After |
|---|---|---|
| Container idle `RssAnon` — *what a second instance costs* | 1,212 kB | **1,560–2,416 kB** |
| Container idle `VmRSS` | 7,244 kB | 10,372 kB |
| `docker stats` (cgroup) | 3.48 MiB | **2.9 MiB** |
| Console on vs off, CPU per run | **+15%** (55.0 vs 47.5 ms) | **+0.0%** (64.0 vs 64.0 ms) |
| Console on vs off, anonymous memory | **+3,600 kB** | **+36 kB** |
| Throughput, 8 replicas vs 1 | 1.0x (the defaults contradicted) | **1.9x** |
| Cost of 8 replicas vs 1 | +1,960 kB | **±0 kB** |
| In-process init → ready | 18 ms | **0.64 ms** (host) / **1.6 ms** (container) |
| — of which model catalogue | 14–17 ms | **0.07 ms** |
| `minion check` process lifetime | 90–140 ms | **41–55 ms** (median 43) |
| `open()` during `check` | 750 | **582** |
| Thread stacks at 8 worker threads | 2 MB each | **512 kB each** (9 mappings, 0 of 2 MB) |
| Binary `.text` (default features) | 11.9 MB | **10.6 MB** |
| Image filesystem | 12.8 MB | 26.3 MB |
| Image layers (what a pull transfers) | 6.07 MB | 10.6 MB |
| **Stack per deployment** | **809 MB, 3 containers** | **2.9 MB, 1 container** |
| Container memory limit | 512 MB | **128 MB** |
| Tests | 407 | **456** (+13 `#[ignore]`d perf/network) |

Three notes on reading the table:

- **The image grew and that is the intended trade.** `opt-level = 3` buys ~30%
  of CPU per run for file-backed text the node pays for once; the vendored
  OpenSSL is what makes a *secured* external broker reachable at all; the symbol
  table is kept so the shipped binary can be profiled. Meanwhile the default
  build's `.text` *shrank*, because F6 removed `aws-lc-rs` and F19 removed
  librdkafka from a build that does not ask for them.
- **`RssAnon` moved ~1 MB in the container, not down.** That is mimalloc, and
  it very nearly went the wrong way: mimalloc's default eager arena commit
  measured **9,372 kB** of idle `RssAnon` — 7 MB worse than mallocng — which
  fails F8's own adoption criterion. `MIMALLOC_ARENA_EAGER_COMMIT=0` in the
  image keeps the allocator's throughput and gives the memory back. The
  criterion was worth having.
- **Cold start is now bounded by Docker, not by minion.** `docker run … check`
  is 820–1250 ms, essentially unchanged, while the process inside is ready in
  1.6 ms. There is nothing left to win here inside the binary.

### 10.2 What landed

| # | Status | Where |
|---|---|---|
| **F1** | done | `src/triggers/kafka.rs` — `DENSITY_DEFAULTS` applied in `consumer_config()` before `extra`; two tests pin the values and the override precedence |
| **F2** | done | `src/triggers/kafka.rs` — permit-before-`recv` spawn; `src/triggers/offsets.rs` is new and holds the contiguous-prefix tracker (8 tests) |
| **F3** | done | `src/monitor/trace.rs` — `Detail::lazy`, `TraceBus::wants_detail()`; `src/llm/loop.rs` — budget-aware newest-first `render_request`, `to_string` not `to_string_pretty` |
| **F4** | **blocked upstream** | see §10.4 |
| **F5** | done | `shared_http_client()` in `src/llm/models.rs`, injected via rig's `ClientBuilder::http_client()` into every model and into the MCP HTTP transport |
| **F6** | done | `aws-lc-rs` is out of the build graph — verified with `cargo tree -e normal -i aws-lc-rs`. `reqwest/rustls-no-provider` + pinned `rustls/ring`, provider installed in `main()`, covered by `tests/tls.rs` doing a real handshake |
| **F7** | done | `opt-level = 3`, `strip = "debuginfo"` (the symbol table is kept so the shipped binary can be profiled) |
| **F8** | done | `mimalloc` as `#[global_allocator]` under `cfg(target_env = "musl")` only |
| **F9** | done | `connect_lazy` + `tools.database_max_connections` (default **2**) + `database_idle_timeout_secs` |
| **F10** | done | `DEFAULT_BUFFER` 500 → 100, detail ceiling 8 KB → 2 KB and now configurable; the ring no longer pre-reserves |
| **F11** | done | the transcript holds a 512-byte preview plus `result_bytes`; the full payload stays in the history, where the model reads it |
| **F12** | done | `VecDeque::pop_front`, converted to a `Vec` once at the end of a run |
| **F13** | done | `AtomicU64` deadline, no `.await`; `admit`/`record_success`/`record_failure`/`state` are now sync |
| **F14** | done | `thread_stack_size(512 * 1024)` |
| **F15** | done | `benches/agent.rs` (divan), `tests/footprint.rs`, `tests/deployment.rs`, `tests/tls.rs`, `tests/support/fake_provider.rs` |
| **F16** | done | implicit `replicas` derives from `max_concurrent_runs`; `Config::concurrency_advice()` warns when a declared topology cannot reach the cap |
| **F17** | done | `docker-compose.yml` is one service; `docker-compose.broker.yml` and `docker-compose.postgres.yml` are opt-in overlays, the broker capped at `-Xmx512m -Xms128m` |
| **F18** | done, **amended** | see §10.3 |
| **F19** | done | `kafka` cargo feature, default off; `--kafka` without it exits non-zero naming the feature; `KafkaConfig` still parses either way |
| **F20** | done | 64 M request / 128 M limit, one published port, no `depends_on` |
| **F21** | done | `src/tools/publisher.rs` is new: `EventPublisher` moved out of the Kafka module, `StdoutPublisher`/`NullPublisher` added, and `AppState::publisher` is **no longer an `Option`** |
| **F22** | **not started** | `kafka_read`/`kafka_ack`. A new capability rather than an optimization; the four footprint constraints it must respect are unchanged and `DENSITY_DEFAULTS` is now a `pub const` it can reuse per pooled consumer |

### 10.3 F18 was amended, and the amendment is the better trade

The plan specified `features = ["ssl-vendored", "sasl"]`. `rdkafka-sys` maps
`sasl` to `gssapi`, which needs the **system cyrus-sasl development package** at
build time — on every developer machine, every CI image and the Alpine builder
stage — and the build fails outright without it, which is how this was found.

Reading `rdkafka-sys/build.rs` settles what is actually required:

```
if CARGO_FEATURE_SSL:     WITH_SSL=1, WITH_SASL_SCRAM=1, WITH_SASL_OAUTHBEARER=1
if CARGO_FEATURE_GSSAPI:  WITH_SASL=1   (+ the cyrus-sasl dependency)
```

`ssl-vendored` alone therefore reaches every managed broker the finding named —
Confluent Cloud (PLAIN), MSK (OAUTHBEARER/IAM), Redpanda Cloud and Aiven
(SCRAM-SHA-512). Only Kerberos needs cyrus-sasl, so it became its own feature:

```toml
kafka        = ["dep:rdkafka", "rdkafka/ssl-vendored"]
kafka-gssapi = ["kafka", "rdkafka/gssapi-vendored"]
```

The redaction guard rail F18 asked for shipped with it rather than after:
`KafkaConfig` implements `Debug` and `Serialize` by hand, so a credential in
`extra` cannot reach a log line, a config dump or a console payload. Keys
survive, values do not — "is `sasl.password` set at all" is the first question a
broker refusal raises.

### 10.4 F4 is blocked by `rig-core` 0.41, and this is why

The finding proposed caching the tool definitions and borrowing the history.
Neither is possible at this version, because both builder methods take
ownership:

```rust
pub fn messages(self, messages: impl IntoIterator<Item = Message>) -> Self
pub fn tools(self, tools: Vec<ToolDefinition>) -> Self
```

A cached `Arc<Vec<ToolDefinition>>` still has to be deep-cloned to satisfy
`tools(Vec<_>)`, so caching would add a mutex and a comparison and save nothing.
An implementation was written, measured against the API, and **reverted** —
a "fix" that measures as a small regression is worse than the problem. The
reasoning is recorded on `RigBrain` itself so it is not re-derived, and
`benches/agent.rs::turn_cpu_scaling` plus
`tests/footprint.rs::turn_cpu_scaling_is_flat` measure the curve, so the day
`rig` gains a borrowing API the win is visible rather than assumed.

### 10.5 Two behaviour changes an operator should know about

Both are deliberate, both are documented where an operator will meet them, and
both have a way back.

**`GET /console/log` on an unwatched run shows summaries, not bodies.** F3's
gate is a live subscriber, not the `console_enabled` flag — because that flag
defaults to `true`, so gating on it alone was what made every deployment pay.
Opening the console page attaches the SSE stream, so the interactive path is
unchanged. `observability.trace_detail_always = true` restores the old
behaviour at the old cost.

**A default deployment now starts several worker replicas.** `max_concurrent_runs`
defaulted to 4 against one replica, which made it a number that did nothing.
Replicas now follow it, so the default process runs four agents rather than
advertising four and running one. `max_concurrent_runs = 1` produces exactly one
worker, keeping its bare name.

### 10.6 Deferred, with reasons

- **F22** (`kafka_read`/`kafka_ack`) — a capability, not an optimization. Phase
  1C in full.
- **`WebhookPublisher`** — the plan sequences it after F5 so it reuses the
  shared client. F5 has landed, so it is now unblocked; `EventPublisher` is the
  only seam it needs.
- **`webpki-roots`** — would remove the last of F5's 738 `/etc/ssl/certs` opens
  and take with it an operator's ability to mount a corporate root. Worth a
  feature, not a default. `tests/footprint.rs::startup_opens_few_files` is
  therefore budgeted at 400 rather than §5's eventual 50.
- **`opt-level = "s"`** — the untested middle ground of F7. The harness to
  compare it now exists.
- **Soak tests (5.3, 5.4)** — 10,000 runs is a CI job, not a working-tree step.

### 10.7 The harness caught itself three times, and that is the finding

§9.5 records one test discarded as invalid, with the lesson "control for the
harness before trusting a result". Building the Phase 0 harness reproduced that
lesson three more times, and each one would have shipped a flattering number:

1. **`ScriptedBrain` recorded every history it was handed** — a deep clone of
   the whole conversation each turn, *retained*. That is O(n²) in precisely the
   quantity `turn_cpu_scaling` measures. It read **+482%** growth; the true
   figure with `ScriptedBrain::quiet` is **+34%**.
2. **The fake provider's turn counter survived between measurements.** The
   second phase of the throughput test reused the first phase's prompts, so
   every run terminated on its first completion — reading as a **4x throughput
   improvement**.
3. **That counter was keyed on `messages[0]`**, which `rig` renders as the
   system preamble — identical for every run. Every concurrent conversation in
   the process therefore shared one counter, with the same effect.

All three were caught by `FakeProvider::assert_faster_than`, which refuses a
result within 80% of the stub's own measured ceiling. **The control was worth
more than any individual measurement it guarded**, and it is the piece of Phase
0 most worth keeping if anything here is ever trimmed.

A fourth, smaller version of the same mistake was in the footprint suite rather
than the load one: `thread_stacks_are_not_two_megabytes_each` compared `VmSize`
at two thread counts and read **66 MB per thread**. Real, and nothing to do with
stacks — glibc reserves a 64 MB `ptmalloc` arena per thread, and mimalloc
reserves a gigabyte of address space up front. The stacks are visible directly
in `/proc/<pid>/maps` as nine mappings of exactly 512 kB, which is what the test
now asserts.
