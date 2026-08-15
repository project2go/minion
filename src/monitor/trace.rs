//! Live run tracing: what the agent is doing, *right now*.
//!
//! `tracing` logs go to stdout, where nobody watching a running agent can see
//! the shape of a run without shelling into the container. This module is the
//! second, structured stream: every reasoning step, every request sent to the
//! model, every completion that came back, every tool call and its result --
//! published as discrete events that the web console renders as a rolling
//! terminal.
//!
//! Three properties are load-bearing, because this is a debug surface attached
//! to a process expected to run for weeks:
//!
//! * **Bounded.** The replay buffer is a ring of fixed capacity and every text
//!   field is clipped. A model that hands a tool 10 MB of JSON must not be able
//!   to grow the console's memory by 10 MB.
//! * **Lossy, never blocking.** Publishing is a `broadcast::send`, which drops
//!   for slow receivers rather than back-pressuring the agent. A console that
//!   cannot keep up loses events; the run does not slow down.
//! * **Free when unused.** [`TraceBus::disabled`] makes every publish an early
//!   return, so a deployment that does not want the console pays nothing beyond
//!   an `Option` check per event.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tokio::sync::broadcast;

/// Events retained for replay when a console connects mid-run.
pub const DEFAULT_BUFFER: usize = 500;

/// Ceiling on one event's payload text (prompt, completion, tool result).
///
/// Generous enough to read an argument list or a completion in full, small
/// enough that a ring of `DEFAULT_BUFFER` events cannot exceed a few MB.
pub const MAX_DETAIL_BYTES: usize = 8 * 1024;

/// How many events the broadcast channel holds for a lagging subscriber.
const CHANNEL_CAPACITY: usize = 1024;

/// What kind of step an event describes.
///
/// The console styles each kind differently, so this doubles as the display
/// vocabulary: keep the set small and the names stable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// A run started: the prompt, the model, the budget.
    RunStart,
    /// A new ReAct iteration began.
    Turn,
    /// A completion request went to the provider.
    LlmRequest,
    /// A completion came back.
    LlmResponse,
    /// The model asked for a tool, with its arguments.
    ToolCall,
    /// A tool returned (or failed).
    ToolResult,
    /// The run finished, one way or another.
    RunEnd,
    /// Anything else worth showing an operator (compaction, retries).
    Note,
}

impl EventKind {
    /// Stable lowercase name, also used as the SSE event name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunStart => "run_start",
            Self::Turn => "turn",
            Self::LlmRequest => "llm_request",
            Self::LlmResponse => "llm_response",
            Self::ToolCall => "tool_call",
            Self::ToolResult => "tool_result",
            Self::RunEnd => "run_end",
            Self::Note => "note",
        }
    }
}

/// One line in the live log.
///
/// `summary` is the one-line form the console prints; `detail` is the expandable
/// payload (the messages sent, the completion text, the tool arguments).
#[derive(Debug, Clone, Serialize)]
pub struct TraceEvent {
    /// Monotone within a process. Consoles resume with `?since=<seq>`.
    pub seq: u64,
    /// Unix epoch milliseconds, so the browser can format in local time.
    pub at_ms: u64,
    pub kind: EventKind,
    /// Which run this belongs to; lets the console group interleaved workers.
    pub run_id: String,
    /// Which worker produced it.
    pub worker: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ok: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// Fan-out point for trace events, plus a replay ring for late subscribers.
///
/// Cloning is by `Arc`; one bus is built at startup and shared by every worker.
pub struct TraceBus {
    tx: broadcast::Sender<Arc<TraceEvent>>,
    /// Recent events, newest last. Bounded by `capacity`.
    recent: Mutex<VecDeque<Arc<TraceEvent>>>,
    capacity: usize,
    seq: AtomicU64,
    enabled: bool,
}

impl TraceBus {
    /// A live bus retaining `capacity` events for replay.
    pub fn new(capacity: usize) -> Arc<Self> {
        let capacity = capacity.max(1);
        let (tx, _) = broadcast::channel(CHANNEL_CAPACITY);
        Arc::new(Self {
            tx,
            recent: Mutex::new(VecDeque::with_capacity(capacity.min(1024))),
            capacity,
            seq: AtomicU64::new(0),
            enabled: true,
        })
    }

    /// A bus that accepts events and discards them.
    ///
    /// Used when the console is switched off, so call sites stay unconditional
    /// and the cost of tracing collapses to one boolean test.
    pub fn disabled() -> Arc<Self> {
        let (tx, _) = broadcast::channel(1);
        Arc::new(Self {
            tx,
            recent: Mutex::new(VecDeque::new()),
            capacity: 0,
            seq: AtomicU64::new(0),
            enabled: false,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Stamp, retain, and fan out one event.
    ///
    /// Returns the sequence number assigned, or `None` when tracing is off.
    pub fn publish(&self, draft: EventDraft) -> Option<u64> {
        if !self.enabled {
            return None;
        }

        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let event = Arc::new(TraceEvent {
            seq,
            at_ms: now_ms(),
            kind: draft.kind,
            run_id: draft.run_id,
            worker: draft.worker,
            summary: clip(&draft.summary, 512),
            detail: draft.detail.map(|d| clip(&d, MAX_DETAIL_BYTES)),
            turn: draft.turn,
            tool: draft.tool,
            ok: draft.ok,
            duration_ms: draft.duration_ms,
        });

        // A poisoned lock must not take the agent down: tracing is a debug
        // surface, and losing the replay ring is strictly better than a panic
        // propagating into the run that was being traced.
        if let Ok(mut recent) = self.recent.lock() {
            if recent.len() == self.capacity {
                recent.pop_front();
            }
            recent.push_back(Arc::clone(&event));
        }

        // Err just means "nobody is listening", which is the normal case.
        let _ = self.tx.send(event);
        Some(seq)
    }

    /// Live events from now on. Lagging receivers skip, they do not block.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<TraceEvent>> {
        self.tx.subscribe()
    }

    /// Retained events with `seq >= since`, oldest first.
    pub fn replay(&self, since: u64) -> Vec<Arc<TraceEvent>> {
        let Ok(recent) = self.recent.lock() else {
            return Vec::new();
        };
        recent
            .iter()
            .filter(|event| event.seq >= since)
            .cloned()
            .collect()
    }

    /// Next sequence number that will be assigned. The console shows it as a
    /// crude "how much has happened" counter.
    pub fn next_seq(&self) -> u64 {
        self.seq.load(Ordering::Relaxed)
    }

    /// Attach a run to this bus. Cheap; one per run.
    pub fn run(self: &Arc<Self>, run_id: impl Into<String>, worker: impl Into<String>) -> RunTrace {
        RunTrace {
            bus: Arc::clone(self),
            run_id: Arc::from(run_id.into().as_str()),
            worker: Arc::from(worker.into().as_str()),
        }
    }
}

/// An event before the bus stamps it.
#[derive(Debug)]
pub struct EventDraft {
    pub kind: EventKind,
    pub run_id: String,
    pub worker: String,
    pub summary: String,
    pub detail: Option<String>,
    pub turn: Option<usize>,
    pub tool: Option<String>,
    pub ok: Option<bool>,
    pub duration_ms: Option<u64>,
}

/// A bus bound to one run, so call sites in the loop stay one line long.
#[derive(Clone)]
pub struct RunTrace {
    bus: Arc<TraceBus>,
    run_id: Arc<str>,
    worker: Arc<str>,
}

impl RunTrace {
    pub fn run_id(&self) -> &str {
        &self.run_id
    }

    fn draft(&self, kind: EventKind, summary: String) -> EventDraft {
        EventDraft {
            kind,
            run_id: self.run_id.to_string(),
            worker: self.worker.to_string(),
            summary,
            detail: None,
            turn: None,
            tool: None,
            ok: None,
            duration_ms: None,
        }
    }

    /// The task arrived and the loop is about to think about it.
    pub fn run_start(&self, model: &str, max_turns: usize, tools: usize, prompt: &str) {
        self.bus.publish(EventDraft {
            detail: Some(prompt.to_string()),
            ..self.draft(
                EventKind::RunStart,
                format!("run started on {model} (budget {max_turns} turns, {tools} tools)"),
            )
        });
    }

    /// A new ReAct iteration.
    pub fn turn(&self, turn: usize, max_turns: usize, messages: usize) {
        self.bus.publish(EventDraft {
            turn: Some(turn),
            ..self.draft(
                EventKind::Turn,
                format!("turn {turn}/{max_turns} -- {messages} messages in context"),
            )
        });
    }

    /// What went to the provider.
    pub fn llm_request(&self, turn: usize, model: &str, messages: usize, body: String) {
        self.bus.publish(EventDraft {
            turn: Some(turn),
            detail: Some(body),
            ..self.draft(
                EventKind::LlmRequest,
                format!("-> {model}: {messages} messages"),
            )
        });
    }

    /// What came back.
    pub fn llm_response(&self, turn: usize, text: &str, calls: &[String], elapsed_ms: u64) {
        let summary = if calls.is_empty() {
            "<- completion: final answer".to_string()
        } else {
            format!(
                "<- completion: {} tool call(s): {}",
                calls.len(),
                calls.join(", ")
            )
        };
        let detail = if text.trim().is_empty() {
            None
        } else {
            Some(text.to_string())
        };
        self.bus.publish(EventDraft {
            turn: Some(turn),
            detail,
            duration_ms: Some(elapsed_ms),
            ..self.draft(EventKind::LlmResponse, summary)
        });
    }

    /// A tool is about to run, with the arguments the model chose.
    pub fn tool_call(&self, turn: usize, tool: &str, arguments: &serde_json::Value) {
        self.bus.publish(EventDraft {
            turn: Some(turn),
            tool: Some(tool.to_string()),
            detail: Some(pretty(arguments)),
            ..self.draft(EventKind::ToolCall, format!("calling `{tool}`"))
        });
    }

    /// What the tool returned -- including the error text a failure hands back
    /// to the model, which is usually the most useful line in the whole log.
    pub fn tool_result(&self, turn: usize, tool: &str, ok: bool, elapsed_ms: u64, result: &str) {
        let verdict = if ok { "ok" } else { "FAILED" };
        self.bus.publish(EventDraft {
            turn: Some(turn),
            tool: Some(tool.to_string()),
            ok: Some(ok),
            duration_ms: Some(elapsed_ms),
            detail: Some(result.to_string()),
            ..self.draft(
                EventKind::ToolResult,
                format!("`{tool}` returned {verdict} in {elapsed_ms}ms"),
            )
        });
    }

    /// Terminal event for the run.
    pub fn run_end(&self, ok: bool, turns: usize, elapsed_ms: u64, outcome: &str) {
        let verdict = if ok { "completed" } else { "failed" };
        self.bus.publish(EventDraft {
            ok: Some(ok),
            turn: Some(turns),
            duration_ms: Some(elapsed_ms),
            detail: Some(outcome.to_string()),
            ..self.draft(
                EventKind::RunEnd,
                format!("run {verdict} after {turns} turn(s) in {elapsed_ms}ms"),
            )
        });
    }

    /// Anything else an operator should see in the stream.
    pub fn note(&self, turn: Option<usize>, message: impl Into<String>) {
        self.bus.publish(EventDraft {
            turn,
            ..self.draft(EventKind::Note, message.into())
        });
    }
}

/// Best-effort JSON rendering; a value that will not serialize is still worth
/// showing in `Debug` form rather than dropping the event.
fn pretty(value: &serde_json::Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

/// Truncate on a char boundary, marking that we did.
fn clip(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_string();
    }
    let mut end = limit;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n[... {} more bytes truncated]",
        &text[..end],
        text.len() - end
    )
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn bus() -> Arc<TraceBus> {
        TraceBus::new(3)
    }

    #[tokio::test]
    async fn subscribers_see_events_as_they_happen() {
        let bus = bus();
        let mut rx = bus.subscribe();
        bus.run("run-1", "worker-a").tool_call(
            1,
            "http_request",
            &serde_json::json!({"url": "https://x"}),
        );

        let event = rx.recv().await.expect("event delivered");
        assert_eq!(event.kind, EventKind::ToolCall);
        assert_eq!(event.tool.as_deref(), Some("http_request"));
        assert_eq!(event.run_id, "run-1");
        assert_eq!(event.worker, "worker-a");
        assert!(
            event
                .detail
                .as_deref()
                .expect("arguments attached")
                .contains("https://x"),
        );
    }

    #[test]
    fn the_replay_ring_is_bounded_and_keeps_the_newest() {
        let bus = bus();
        let trace = bus.run("run-1", "worker-a");
        for turn in 1..=5 {
            trace.turn(turn, 50, turn);
        }

        let replay = bus.replay(0);
        assert_eq!(replay.len(), 3, "capacity is 3");
        assert_eq!(replay[0].seq, 2, "the oldest two were evicted");
        assert_eq!(replay[2].seq, 4);
    }

    #[test]
    fn replay_resumes_from_a_sequence_number() {
        let bus = bus();
        let trace = bus.run("run-1", "worker-a");
        trace.turn(1, 50, 1);
        trace.turn(2, 50, 2);
        trace.turn(3, 50, 3);

        let replay = bus.replay(2);
        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].seq, 2);
        assert_eq!(bus.next_seq(), 3);
    }

    #[test]
    fn a_disabled_bus_retains_nothing() {
        let bus = TraceBus::disabled();
        assert!(!bus.is_enabled());
        bus.run("run-1", "worker-a").run_end(true, 2, 10, "done");
        assert!(bus.replay(0).is_empty());
        assert_eq!(bus.next_seq(), 0);
    }

    #[test]
    fn oversized_payloads_are_clipped_not_stored() {
        let bus = bus();
        let huge = "x".repeat(MAX_DETAIL_BYTES * 2);
        bus.run("run-1", "worker-a")
            .tool_result(1, "file_read", true, 5, &huge);

        let event = bus.replay(0).pop().expect("event retained");
        let detail = event.detail.as_deref().expect("result attached");
        assert!(detail.len() < huge.len());
        assert!(detail.contains("truncated"));
    }

    #[test]
    fn clipping_never_splits_a_character() {
        // 'é' is two bytes, so a limit of 3 lands mid-character.
        let clipped = clip("aéb", 3);
        assert!(clipped.starts_with("aé") || clipped.starts_with('a'));
        assert!(clipped.contains("truncated"));
    }

    #[test]
    fn a_final_answer_reads_differently_from_a_tool_turn() {
        let bus = bus();
        let trace = bus.run("run-1", "worker-a");
        trace.llm_response(1, "here you go", &[], 120);
        trace.llm_response(2, "", &["file_read".into()], 90);

        let replay = bus.replay(0);
        assert!(replay[0].summary.contains("final answer"));
        assert_eq!(replay[0].detail.as_deref(), Some("here you go"));
        assert!(replay[1].summary.contains("file_read"));
        assert_eq!(
            replay[1].detail, None,
            "an empty completion carries no body"
        );
    }
}
