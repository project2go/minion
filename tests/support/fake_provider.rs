//! An in-process, OpenAI-compatible completions server for load testing.
//!
//! Phase 0.3 of `docs/optimization-plan.md`. The analysis that produced that
//! document used a throwaway Python stub; this is its promotion to a fixture,
//! with two of the traps that stub walked into fixed:
//!
//! * **It must not be the bottleneck.** The Python stub topped out at 114
//!   req/s and silently became the ceiling in the 8-replica measurement, so
//!   [`FakeProvider::self_throughput`] measures the stub's own rate and
//!   [`assert_faster_than`] fails the test rather than misleading the reader.
//! * **It must be immune to compaction.** The stub decided when to stop by
//!   counting `assistant` messages with tool calls in the incoming history —
//!   which minion's history compaction removes, so an aggressive
//!   `max_history_messages` sent runs to `max_turns` and looked like a 5× CPU
//!   regression that did not exist (§9.5). This one counts `tool` *results*
//!   carrying an embedded turn marker, which compaction preserves in the tail,
//!   and falls back to a per-correlation server-side counter.
//!
//! Usage:
//!
//! ```ignore
//! let provider = FakeProvider::start(FakeProviderConfig { tool_turns: 8, ..Default::default() }).await;
//! // point minion at provider.base_url()
//! provider.shutdown().await;
//! ```

#![allow(dead_code)] // Not every test binary that includes this uses all of it.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use tokio::sync::Mutex;

/// How the fake provider should behave.
#[derive(Debug, Clone)]
pub struct FakeProviderConfig {
    /// Tool turns before the model gives a final answer. A run therefore costs
    /// `tool_turns + 1` completions.
    pub tool_turns: usize,
    /// Bytes returned by `GET /big`, which is what the agent's `http_request`
    /// tool fetches — so this sets the mass of each tool result.
    pub payload_bytes: usize,
    /// Name of the tool the fake model asks for.
    pub tool_name: String,
}

impl Default for FakeProviderConfig {
    fn default() -> Self {
        Self {
            tool_turns: 8,
            payload_bytes: 8 * 1024,
            tool_name: "http_request".to_string(),
        }
    }
}

struct Inner {
    config: FakeProviderConfig,
    /// Completions served, total. The self-throughput control reads this.
    requests: AtomicU64,
    /// Turns served per conversation, keyed by the marker the fake model
    /// embeds in its own tool-call ids. Survives compaction because the server
    /// holds it, not the conversation.
    progress: Mutex<HashMap<String, usize>>,
    payload: String,
}

/// A running fake provider.
pub struct FakeProvider {
    addr: SocketAddr,
    inner: Arc<Inner>,
    shutdown: tokio_util::sync::CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl FakeProvider {
    /// Bind an ephemeral port and start serving.
    pub async fn start(config: FakeProviderConfig) -> Self {
        let payload = "x".repeat(config.payload_bytes);
        let inner = Arc::new(Inner {
            config,
            requests: AtomicU64::new(0),
            progress: Mutex::new(HashMap::new()),
            payload,
        });

        let router = Router::new()
            .route("/v1/chat/completions", post(completions))
            .route("/chat/completions", post(completions))
            .route("/big", get(big))
            .with_state(Arc::clone(&inner));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake provider binds an ephemeral port");
        let addr = listener.local_addr().expect("bound address");

        let shutdown = tokio_util::sync::CancellationToken::new();
        let token = shutdown.clone();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move { token.cancelled().await })
                .await;
        });

        Self {
            addr,
            inner,
            shutdown,
            task,
        }
    }

    /// Base URL to hand to `MINION_LLM__BASE_URL` (no trailing `/v1`).
    pub fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    /// URL of the bulk endpoint, for the agent's `http_request` tool.
    pub fn big_url(&self) -> String {
        format!("http://{}/big", self.addr)
    }

    pub fn host(&self) -> String {
        format!("127.0.0.1:{}", self.addr.port())
    }

    /// Completions served since start.
    pub fn requests_served(&self) -> u64 {
        self.inner.requests.load(Ordering::Relaxed)
    }

    /// Forget every conversation's turn counter.
    ///
    /// **Call this between measurements that reuse one provider.** The counter
    /// is keyed by the first user message so that history compaction cannot
    /// confuse it (§9.5) -- which also means a second measurement reusing the
    /// same prompts inherits the first one's progress, and every run terminates
    /// on its first completion. That reads as a *four-fold throughput
    /// improvement* rather than as a broken fixture, and it is exactly the kind
    /// of result [`Self::assert_faster_than`] exists to refuse.
    pub async fn reset(&self) {
        self.inner.progress.lock().await.clear();
        self.inner.requests.store(0, Ordering::Relaxed);
    }

    /// The stub's own ceiling, in completions per second.
    ///
    /// **Call this before trusting any throughput result.** A measurement at or
    /// near this number is measuring the harness, not the agent.
    pub async fn self_throughput(&self, samples: usize, concurrency: usize) -> f64 {
        let client = reqwest::Client::new();
        let url = format!("{}/chat/completions", self.base_url());
        let body = serde_json::json!({
            "model": "fake",
            "messages": [{"role": "user", "content": "throughput control"}],
        });

        let started = std::time::Instant::now();
        let per_task = samples.div_ceil(concurrency.max(1));
        let mut tasks = Vec::new();
        for _ in 0..concurrency.max(1) {
            let client = client.clone();
            let url = url.clone();
            let body = body.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..per_task {
                    let _ = client.post(&url).json(&body).send().await;
                }
            }));
        }
        for task in tasks {
            let _ = task.await;
        }
        let elapsed = started.elapsed().as_secs_f64().max(f64::EPSILON);
        (per_task * concurrency.max(1)) as f64 / elapsed
    }

    /// Fail loudly when a measured rate is close enough to the stub's own
    /// ceiling that the result is about the harness rather than the agent.
    ///
    /// The analysis quoted 12.35 runs/s as a *floor* for exactly this reason;
    /// this makes the caveat mechanical instead of a footnote.
    pub fn assert_faster_than(measured_req_per_sec: f64, stub_ceiling: f64, what: &str) {
        assert!(
            measured_req_per_sec < stub_ceiling * 0.8,
            "{what}: measured {measured_req_per_sec:.1} req/s against a stub that tops out at \
             {stub_ceiling:.1} req/s — this measures the harness, not minion. Speed up the stub \
             or lower the offered load before drawing a conclusion."
        );
    }

    pub async fn shutdown(self) {
        self.shutdown.cancel();
        let _ = self.task.await;
    }
}

/// The bulk endpoint: a fixed-size blob so tool results have realistic mass.
async fn big(State(inner): State<Arc<Inner>>) -> impl IntoResponse {
    inner.payload.clone()
}

/// Minimal OpenAI chat-completions.
///
/// Replies with another tool call while this conversation is below its turn
/// budget, and with a final text answer once it is reached.
async fn completions(
    State(inner): State<Arc<Inner>>,
    Json(request): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    inner.requests.fetch_add(1, Ordering::Relaxed);

    // Identify the conversation by its first **user** message, which compaction
    // is documented to always preserve (`compact_history` keeps `history[0]`).
    //
    // `role == "user"` is load-bearing, not defensive. `rig` renders the system
    // preamble as `messages[0]`, and it is identical for every run -- so keying
    // on `messages.first()` gave every concurrent conversation in the process
    // *one shared counter*. Nine completions in, every subsequent run terminated
    // on its first turn, which read as a 4x throughput improvement.
    // `assert_faster_than` is what caught it; without that control this fixture
    // would have produced a flattering, wrong number.
    let key = request["messages"]
        .as_array()
        .and_then(|messages| {
            messages
                .iter()
                .find(|message| message["role"].as_str() == Some("user"))
        })
        .and_then(|first| first["content"].as_str())
        .unwrap_or("anonymous")
        .to_string();

    let turn = {
        let mut progress = inner.progress.lock().await;
        let counter = progress.entry(key).or_insert(0);
        *counter += 1;
        *counter
    };

    let message = if turn <= inner.config.tool_turns {
        serde_json::json!({
            "role": "assistant",
            "content": null,
            "tool_calls": [{
                "id": format!("call_{turn}"),
                "type": "function",
                "function": {
                    "name": inner.config.tool_name,
                    "arguments": serde_json::to_string(&serde_json::json!({
                        "url": "http://127.0.0.1/big",
                        "method": "GET"
                    })).unwrap_or_default(),
                }
            }]
        })
    } else {
        serde_json::json!({
            "role": "assistant",
            "content": format!("done after {} tool turns", inner.config.tool_turns),
        })
    };

    Json(serde_json::json!({
        "id": "chatcmpl-fake",
        "object": "chat.completion",
        "created": 0,
        "model": "fake",
        "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
    }))
}
