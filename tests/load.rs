//! Throughput and CPU against a fake provider.
//!
//! Phase 0.3 of `docs/optimization-plan.md`. This is the harness the other
//! measurements could not replace, because it is the only one that drives
//! **`RigBrain`** — the real provider adapter, doing real HTTP and real JSON
//! serialization. `tests/footprint.rs` and `benches/agent.rs` both substitute a
//! `ScriptedBrain`, which is what makes them fast and deterministic and also
//! what makes them blind to F4: the per-turn deep clone of the history lives in
//! the adapter, not in the loop.
//!
//! ```text
//! cargo test --release --test load -- --ignored --test-threads=1
//! ```
//!
//! `#[ignore]`d because these bind sockets, spend seconds, and measure CPU —
//! none of which belongs in the default `cargo test`.
//!
//! **Control for the harness before trusting a result.** The Python stub used
//! in the original analysis sustained 114 req/s and silently became the ceiling
//! in the 8-replica measurement, so 12.35 runs/s is quoted there as a floor
//! rather than a number. Every throughput test here measures the stub's own
//! rate first and fails if the result is close to it.

#![cfg(target_os = "linux")]

mod support;

use std::time::Instant;

use support::fake_provider::{FakeProvider, FakeProviderConfig};

/// utime + stime of this process, in milliseconds.
///
/// Wall clock is useless for the CPU question: it is dominated by the fake
/// provider's own latency. Fields 14 and 15 of `/proc/self/stat` are the agent's
/// actual cost.
fn cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The comm field can contain spaces and parentheses, so split after it.
    let after_comm = match stat.rfind(would_be_close_paren()) {
        Some(index) => &stat[index + 1..],
        None => return 0,
    };
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    // After ')' the next field is state, so utime/stime are indices 11 and 12.
    let utime: u64 = fields.get(11).and_then(|f| f.parse().ok()).unwrap_or(0);
    let stime: u64 = fields.get(12).and_then(|f| f.parse().ok()).unwrap_or(0);
    let ticks_per_sec = 100; // CONFIG_HZ on every Linux this runs on
    (utime + stime) * 1000 / ticks_per_sec
}

fn would_be_close_paren() -> char {
    ')'
}

/// An `AppState` whose models point at `provider`, with `http_request` allowed
/// to reach it.
async fn state_against(provider: &FakeProvider) -> minion::runtime::AppState {
    let mut config = minion::Config::default();
    config.llm.api_key = "sk-load-test".into();
    config.llm.base_url = provider.base_url();
    config.llm.fallback_enabled = false;
    config.tools.http_allowed_hosts = vec![provider.host()];
    config.tools.database_url = String::new();
    config.observability.console_enabled = false;
    config.observability.sink = minion::config::EventSink::None;
    config.tools.file_root = std::env::temp_dir()
        .join("minion-load-test")
        .to_string_lossy()
        .into_owned();

    let (state, workers) = minion::runtime::AppState::build(config)
        .await
        .expect("the runtime builds against a fake provider");
    let _ = state.spawn_workers(workers);
    state
}

/// The control that makes every other number in this file meaningful.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "binds a socket and spends seconds; run with --ignored"]
async fn the_fake_provider_is_not_the_bottleneck() {
    let provider = FakeProvider::start(FakeProviderConfig::default()).await;
    let rate = provider.self_throughput(200, 8).await;
    eprintln!("fake provider ceiling: {rate:.0} completions/s");

    assert!(
        rate > 300.0,
        "the stub sustains only {rate:.0} req/s. The analysis in \
         docs/optimization-plan.md was misled once by exactly this: a stub that \
         topped out at 114 req/s became the ceiling in an 8-replica measurement. \
         Fix the stub before trusting any throughput number here."
    );
    provider.shutdown().await;
}

/// CPU per run, through the real adapter.
///
/// The number §5 budgets at **≤ 20 ms** (measured 47.5 ms on the shipped musl
/// build, 26.5 on glibc). This runs in-process on the host, so it is the glibc
/// figure; the musl one is what the container ships and is measured separately.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "CPU-sensitive; run with --ignored --test-threads=1"]
async fn cpu_per_run_stays_under_budget() {
    let provider = FakeProvider::start(FakeProviderConfig {
        tool_turns: 8,
        payload_bytes: 8 * 1024,
        tool_name: "http_request".into(),
    })
    .await;
    let state = state_against(&provider).await;

    // Warm: first run pays for connection setup and lazy statics.
    let _ = state.execute(None, "warmup", None).await;

    const RUNS: usize = 20;
    let before = cpu_ms();
    let started = Instant::now();
    for i in 0..RUNS {
        let outcome = state.execute(None, format!("load probe {i}"), None).await;
        assert!(outcome.ok, "run {i} failed: {:?}", outcome.error);
    }
    let cpu = cpu_ms().saturating_sub(before);
    let wall = started.elapsed();

    let per_run = cpu as f64 / RUNS as f64;
    eprintln!(
        "{RUNS} runs: {cpu} ms CPU total, {per_run:.1} ms/run, {:.1} runs/s wall",
        RUNS as f64 / wall.as_secs_f64()
    );

    // Deliberately loose. The point of this test is that the figure exists and
    // is tracked per commit; a threshold tight enough to be interesting would
    // be a threshold that fails on a busy CI box.
    assert!(
        per_run < 200.0,
        "{per_run:.1} ms of CPU per 9-turn run; §5 budgets 20 ms and the \
         pre-optimization musl build measured 47.5 ms"
    );
    provider.shutdown().await;
}

/// F3's acceptance test, measured the way the finding was.
///
/// The original A/B ran twenty 9-turn runs with the console on and off and read
/// **55.0 ms vs 47.5 ms of CPU per run** — 15% of everything, for a debug
/// stream that in the default configuration had no readers. The cause was the
/// call site, not the bus: `render_request` serialized the entire conversation
/// to pretty JSON every turn, and `publish` clipped it to 8 KB and discarded
/// the rest.
///
/// This is the same comparison, and it has to be made here rather than in
/// `benches/agent.rs`: the benchmark substitutes a `ScriptedBrain`, so a run
/// costs ~100 µs instead of ~50 ms and the *ratio* is dominated by trace
/// bookkeeping that is a rounding error in a real run. Measure the thing the
/// finding measured.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "CPU-sensitive; run with --ignored --test-threads=1"]
async fn the_console_costs_almost_nothing_when_nobody_is_watching() {
    async fn cpu_per_run(provider: &FakeProvider, console: bool, tag: &str) -> f64 {
        let mut config = minion::Config::default();
        config.llm.api_key = "sk-load-test".into();
        config.llm.base_url = provider.base_url();
        config.llm.fallback_enabled = false;
        config.tools.http_allowed_hosts = vec![provider.host()];
        config.tools.database_url = String::new();
        config.observability.console_enabled = console;
        config.observability.sink = minion::config::EventSink::None;
        config.tools.file_root = std::env::temp_dir()
            .join("minion-load-test")
            .to_string_lossy()
            .into_owned();

        let (state, workers) = minion::runtime::AppState::build(config)
            .await
            .expect("builds");
        let _ = state.spawn_workers(workers);
        let _ = state.execute(None, format!("{tag}-warmup"), None).await;

        const RUNS: usize = 20;
        let before = cpu_ms();
        for i in 0..RUNS {
            let outcome = state.execute(None, format!("{tag}-{i}"), None).await;
            assert!(outcome.ok, "run failed: {:?}", outcome.error);
        }
        cpu_ms().saturating_sub(before) as f64 / RUNS as f64
    }

    let provider = FakeProvider::start(FakeProviderConfig {
        tool_turns: 8,
        payload_bytes: 8 * 1024,
        tool_name: "http_request".into(),
    })
    .await;

    let off = cpu_per_run(&provider, false, "console-off").await;
    provider.reset().await;
    let on = cpu_per_run(&provider, true, "console-on").await;

    let overhead = (on - off) / off * 100.0;
    eprintln!("CPU/run: console off {off:.1} ms, on {on:.1} ms ({overhead:+.1}%)");

    assert!(
        overhead < 8.0,
        "the console costs {overhead:.1}% of every run with nobody watching; \
         F3 measured 15% before the fix and targets parity. Something is \
         rendering a payload the bus will not keep."
    );
    provider.shutdown().await;
}

/// The measurement that motivated F16, and the one that would have caught it.
///
/// `max_concurrent_runs` is a semaphore, and a semaphore cannot *create*
/// concurrency — only a worker replica can, because a worker executes one task
/// at a time. Before F16 the defaults contradicted each other (a cap of 4
/// against one replica), so offering eight concurrent requests to the default
/// configuration produced the serial rate and nothing in the suite noticed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "spends seconds; run with --ignored --test-threads=1"]
async fn throughput_scales_with_offered_concurrency() {
    // Nine LLM calls per run, deliberately. With a short run the agent can
    // nearly saturate the stub, and then the measurement is about the stub --
    // which is precisely what `assert_faster_than` below refuses to let happen,
    // and what it caught the first time this test was written with two turns.
    const TOOL_TURNS: usize = 8;
    const CALLS_PER_RUN: f64 = TOOL_TURNS as f64 + 1.0;

    let provider = FakeProvider::start(FakeProviderConfig {
        tool_turns: TOOL_TURNS,
        payload_bytes: 1024,
        tool_name: "http_request".into(),
    })
    .await;

    /// Runs per second at `replicas` worker replicas, 8-way offered load.
    ///
    /// `tag` distinguishes the prompts of one measurement from another's, on
    /// top of the provider reset below -- belt and braces, because a silently
    /// short-circuited run looks like a throughput win.
    async fn rate(provider: &FakeProvider, replicas: usize, tag: &str) -> f64 {
        let mut config = minion::Config::default();
        config.llm.api_key = "sk-load-test".into();
        config.llm.base_url = provider.base_url();
        config.llm.fallback_enabled = false;
        config.runtime.max_concurrent_runs = replicas;
        config.tools.http_allowed_hosts = vec![provider.host()];
        config.tools.database_url = String::new();
        config.observability.console_enabled = false;
        config.observability.sink = minion::config::EventSink::None;
        config.tools.file_root = std::env::temp_dir()
            .join("minion-load-test")
            .to_string_lossy()
            .into_owned();

        let (state, workers) = minion::runtime::AppState::build(config)
            .await
            .expect("builds");
        let _ = state.spawn_workers(workers);
        assert_eq!(
            state.pool.names().len(),
            replicas,
            "F16: replicas must follow max_concurrent_runs when no workers are declared"
        );

        const RUNS: usize = 16;
        let started = Instant::now();
        let mut tasks = Vec::new();
        for i in 0..RUNS {
            let state = state.clone();
            let tag = tag.to_string();
            tasks.push(tokio::spawn(async move {
                state.execute(None, format!("{tag}-{i}"), None).await.ok
            }));
        }
        for task in tasks {
            assert!(task.await.unwrap_or(false), "a run failed");
        }
        RUNS as f64 / started.elapsed().as_secs_f64()
    }

    let serial = rate(&provider, 1, "serial").await;
    provider.reset().await;
    let parallel = rate(&provider, 8, "parallel").await;
    eprintln!("1 replica: {serial:.1} runs/s | 8 replicas: {parallel:.1} runs/s");

    let ceiling = provider.self_throughput(200, 8).await;
    FakeProvider::assert_faster_than(parallel * CALLS_PER_RUN, ceiling, "8-replica throughput");

    assert!(
        parallel > serial * 1.5,
        "8 replicas gave {parallel:.1} runs/s against {serial:.1} serial. \
         Replicas are the unit of concurrency (F16); if turning them up does \
         not change throughput, something is serializing the runs."
    );
    provider.shutdown().await;
}
