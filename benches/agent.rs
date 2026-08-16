//! Performance regression benchmarks for the agent hot path.
//!
//! Phase 0.1 of `docs/optimization-plan.md`. Every finding in that document is
//! reversible by a well-meaning refactor unless something measures it, and the
//! 402 unit tests measure types rather than cost. These do the other half.
//!
//! Everything here drives the real [`ReactLoop`] through a [`ScriptedBrain`],
//! so there is no network, no broker, no database, and no non-determinism
//! beyond the allocator. Run with:
//!
//! ```text
//! cargo bench --bench agent
//! cargo bench --bench agent -- turn_cpu        # one group
//! ```
//!
//! The numbers that matter are in `docs/optimization-plan.md` §5. Baselines
//! recorded at the time each benchmark was written are in the doc comments, so
//! a future reader can see both the threshold and where it came from.

use std::sync::Arc;

use minion::llm::ReactLoop;
use minion::llm::engine::testing::ScriptedBrain;
use minion::llm::r#loop::RunLimits;
use minion::monitor::trace::TraceBus;
use minion::tools::registry::ToolRegistry;
use minion::tools::registry::testing::EchoTool;
use rig_core::completion::AssistantContent;

fn main() {
    divan::main();
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// One assistant turn asking for `big_tool`, which returns `payload_bytes`.
fn tool_turn(id: &str) -> minion::Result<Vec<AssistantContent>> {
    Ok(vec![AssistantContent::tool_call(
        id,
        "big_tool",
        serde_json::json!({"n": id}),
    )])
}

fn text_turn(text: &str) -> minion::Result<Vec<AssistantContent>> {
    Ok(vec![AssistantContent::text(text)])
}

/// A loop that will run `tool_turns` tool turns and then answer.
///
/// `payload_bytes` sets the size of each tool result, which is what drives the
/// history mass the loop re-serializes every turn.
fn loop_for(tool_turns: usize, payload_bytes: usize, console: bool) -> ReactLoop {
    let mut script: Vec<minion::Result<Vec<AssistantContent>>> = (0..tool_turns)
        .map(|i| tool_turn(&format!("call-{i}")))
        .collect();
    script.push(text_turn("done"));

    let brain = Arc::new(ScriptedBrain::quiet("bench-model", script));

    let mut registry = ToolRegistry::new();
    registry.register_dyn(Arc::new(EchoTool::big("big_tool", payload_bytes)));

    let bus = if console {
        TraceBus::new(500)
    } else {
        TraceBus::disabled()
    };

    ReactLoop::new(brain, Arc::new(registry), tool_turns + 4)
        .with_preamble("You are a benchmark agent. Use tools when asked.")
        .with_limits(RunLimits {
            // High enough that nothing compacts: this benchmark measures the
            // per-turn cost of a growing history, and compaction would cap the
            // very growth being measured.
            max_history_messages: 400,
            max_tool_result_bytes: payload_bytes.max(8 * 1024),
            max_transcript_calls: 100,
        })
        .with_trace(bus, "bench")
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("bench runtime")
}

// ---------------------------------------------------------------------------
// bench_turn_cpu -- the headline number
// ---------------------------------------------------------------------------

/// One 9-turn run with 8 KB tool results, console off.
///
/// Baseline at the time of writing (gnu, `opt-level="z"`, mallocng not in play):
/// the containerised musl equivalent measured **47.5 ms CPU/run** (§2.5).
/// Target after Phase 1–2: **≤ 20 ms** (§5).
#[divan::bench(sample_count = 20)]
fn turn_cpu(bencher: divan::Bencher) {
    let rt = runtime();
    bencher
        .with_inputs(|| loop_for(8, 8 * 1024, false))
        .bench_values(|agent| {
            rt.block_on(async move { agent.run("benchmark task").await.expect("run completes") })
        });
}

/// The same run with the console enabled and **nobody subscribed**.
///
/// F3 measured +15% CPU and +3.6 MB of RSS for a debug surface no one had open,
/// and the payload half of that is gone: no request is rendered and no tool
/// result is copied without a live subscriber.
///
/// **Do not read the ratio here as that 15%.** This benchmark substitutes a
/// `ScriptedBrain`, so a run costs ~100 µs where a real one costs ~50 ms — the
/// provider, the network and the JSON body are all absent. What remains is the
/// event stream itself (one summary string and one ring entry per step), which
/// is ~120 µs per run: about 2x of *this* number and about 0.25% of a real run.
/// `tests/load.rs::the_console_costs_almost_nothing_when_nobody_is_watching`
/// makes the comparison the finding actually made.
///
/// This benchmark's job is to catch a regression in that ~120 µs, not to
/// reproduce the headline figure.
#[divan::bench(sample_count = 20)]
fn turn_cpu_console_on(bencher: divan::Bencher) {
    let rt = runtime();
    bencher
        .with_inputs(|| loop_for(8, 8 * 1024, true))
        .bench_values(|agent| {
            rt.block_on(async move { agent.run("benchmark task").await.expect("run completes") })
        });
}

// ---------------------------------------------------------------------------
// bench_turn_cpu_scaling -- the O(n^2) regression test
// ---------------------------------------------------------------------------

/// Cost per LLM call as the history grows.
///
/// F4: measured 4.00 → 5.33 → 6.35 ms per call at 3, 9 and 17 calls — a 59%
/// rise that is the per-turn re-clone and re-serialization of the whole
/// history. Divide each result by the LLM-call count; the quotient is what must
/// stay flat. `turn_cpu_scaling_is_flat` in `tests/footprint.rs` asserts it.
#[divan::bench(args = [2, 8, 16, 32], sample_count = 10)]
fn turn_cpu_scaling(bencher: divan::Bencher, tool_turns: usize) {
    let rt = runtime();
    bencher
        .with_inputs(|| loop_for(tool_turns, 8 * 1024, false))
        .bench_values(|agent| {
            rt.block_on(async move { agent.run("benchmark task").await.expect("run completes") })
        });
}

// ---------------------------------------------------------------------------
// bench_trace_publish -- guards F3
// ---------------------------------------------------------------------------

/// Publishing an event with nobody listening.
///
/// The bus is documented as "free when unused". The cost that F3 found was not
/// in `publish` but in the *argument* the call site computed before `publish`
/// could decline it — see `trace_detail` below for the pair.
#[divan::bench]
fn trace_publish_no_subscribers(bencher: divan::Bencher) {
    let bus = TraceBus::new(500);
    let trace = bus.run("run-1", "bench");
    let body = "x".repeat(4096);
    bencher.bench(|| {
        let body = body.clone();
        trace.llm_request(1, "model", 40, move || divan::black_box(body))
    });
}

/// The same publish with a live subscriber attached.
#[divan::bench]
fn trace_publish_one_subscriber(bencher: divan::Bencher) {
    let bus = TraceBus::new(500);
    let _rx = bus.subscribe();
    let trace = bus.run("run-1", "bench");
    let body = "x".repeat(4096);
    bencher.bench(|| {
        let body = body.clone();
        trace.llm_request(1, "model", 40, move || divan::black_box(body))
    });
}

// ---------------------------------------------------------------------------
// bench_registry_dispatch
// ---------------------------------------------------------------------------

/// Policy check plus name lookup plus invoke, on a registry of realistic size.
#[divan::bench]
fn registry_dispatch(bencher: divan::Bencher) {
    let rt = runtime();
    let mut registry = ToolRegistry::new();
    for i in 0..12 {
        registry.register_dyn(Arc::new(EchoTool::new(&format!("tool_{i}"))));
    }
    let registry = Arc::new(registry);
    let args = serde_json::json!({"q": "select 1"});

    bencher.bench(|| {
        rt.block_on(async {
            registry
                .invoke("tool_7", divan::black_box(args.clone()))
                .await
                .expect("dispatch")
        })
    });
}

// ---------------------------------------------------------------------------
// bench_compact_history
// ---------------------------------------------------------------------------

/// A run that crosses the compaction boundary repeatedly.
///
/// 40 messages is the shipped `max_history_messages`; 20 tool turns means the
/// window slides several times inside one run.
#[divan::bench(sample_count = 10)]
fn compact_history(bencher: divan::Bencher) {
    let rt = runtime();
    bencher
        .with_inputs(|| {
            let mut agent = loop_for(20, 4096, false);
            agent = agent.with_limits(RunLimits {
                max_history_messages: 40,
                max_tool_result_bytes: 4096,
                max_transcript_calls: 100,
            });
            agent
        })
        .bench_values(|agent| {
            rt.block_on(async move { agent.run("benchmark task").await.expect("run completes") })
        });
}
