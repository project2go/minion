//! REST trigger: `POST /execute`.
//!
//! Two execution modes, because agent runs are slow and callers differ:
//!
//!   * synchronous (default) -- run the loop and return the full outcome. Good
//!     for a caller that wants the answer.
//!   * `"background": true` -- spawn the run and return `202 Accepted`
//!     immediately. Good for a webhook whose sender times out in 10 seconds.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Json};
use axum::routing::{get, post};
use futures::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;
use tracing::{info, instrument};

use crate::monitor::trace::TraceEvent;
use crate::runtime::AppState;
use crate::worker::Assignment;

/// The debug console, served as a single self-contained page.
///
/// Embedded in the binary rather than read from disk: this process ships as a
/// distroless container with no filesystem to speak of, and a console that
/// depends on a mounted asset directory is a console that is missing exactly
/// when an operator needs it.
const CONSOLE_HTML: &str = include_str!("../../assets/console.html");

/// Request body for `POST /execute`.
#[derive(Debug, Deserialize)]
pub struct ExecuteRequest {
    /// The task for the agent.
    pub prompt: String,
    /// Echoed back on the response; useful for correlating async runs.
    #[serde(default)]
    pub correlation_id: Option<String>,
    /// Return `202` immediately and run the agent in the background.
    #[serde(default)]
    pub background: bool,
    /// Route to a named worker, or `role:<role>`. Omitted means "whichever
    /// worker is least busy".
    #[serde(default)]
    pub worker: Option<String>,
}

#[derive(Debug, Serialize)]
struct ErrorBody {
    ok: bool,
    error: String,
}

fn bad_request(message: &str) -> (StatusCode, Json<ErrorBody>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorBody {
            ok: false,
            error: message.to_string(),
        }),
    )
}

#[instrument(skip_all, fields(correlation_id = ?request.correlation_id))]
async fn execute(
    State(state): State<AppState>,
    Json(request): Json<ExecuteRequest>,
) -> axum::response::Response {
    if request.prompt.trim().is_empty() {
        return bad_request("`prompt` must not be empty").into_response();
    }

    if request.background {
        // Hand it to the worker queue and ack. The queue is bounded, so a
        // caller that fires faster than the agent can work is refused rather
        // than allowed to grow the process without limit -- which is what
        // spawning a detached task per request used to do.
        let assignment = Assignment::new(request.prompt, request.correlation_id.clone());
        let routed = state
            .pool
            .route(request.worker.as_deref())
            .and_then(|handle| handle.submit(assignment));

        return match routed {
            Ok(()) => (
                StatusCode::ACCEPTED,
                Json(serde_json::json!({
                    "ok": true,
                    "accepted": true,
                    "correlation_id": request.correlation_id,
                })),
            )
                .into_response(),
            Err(error) => {
                info!(%error, "background run refused");
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(ErrorBody {
                        ok: false,
                        error: error.to_string(),
                    }),
                )
                    .into_response()
            }
        };
    }

    let outcome = state
        .execute(
            request.worker.as_deref(),
            request.prompt,
            request.correlation_id,
        )
        .await;

    // The envelope always carries `ok`; the status code mirrors it so ordinary
    // HTTP tooling (retries, alerts, dashboards) works without parsing bodies.
    let status = if outcome.ok {
        StatusCode::OK
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    (status, Json(outcome)).into_response()
}

/// Lightweight introspection: what can this agent actually do?
async fn describe(State(state): State<AppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "service": state.config.service_name,
        "instance": state.instance,
        "models": state.models.describe(),
        "workers": state.pool.statuses().await,
        "team": state.team.as_ref().map(|team| team.describe()),
    }))
}

/// Per-worker status.
async fn worker_status(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> axum::response::Response {
    let Some(handle) = state.pool.get(&name) else {
        return not_found(&name).into_response();
    };
    match handle.status().await {
        Ok(status) => (StatusCode::OK, Json(status)).into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorBody {
                ok: false,
                error: error.to_string(),
            }),
        )
            .into_response(),
    }
}

/// An operator instruction for a running worker.
#[derive(Debug, Deserialize)]
pub struct ControlRequest {
    /// `pause`, `resume`, `stop`, or `preempt`.
    pub action: String,
    #[serde(default)]
    pub reason: Option<String>,
    /// Required for `preempt`: the task to run instead.
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub correlation_id: Option<String>,
}

/// Steer a worker that is already running.
///
/// This is the operator surface for the control plane: pause a worker while a
/// dependency is drained, stop a task that turned out to be wrong, or preempt
/// it with something more urgent -- none of which can wait for the current run
/// to finish on its own.
async fn control(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(request): Json<ControlRequest>,
) -> axum::response::Response {
    let Some(handle) = state.pool.get(&name) else {
        return not_found(&name).into_response();
    };

    let reason = request.reason.unwrap_or_else(|| "operator request".into());
    let result = match request.action.trim().to_ascii_lowercase().as_str() {
        "pause" => handle.pause().await,
        "resume" => handle.resume().await,
        "stop" => handle.stop(reason.clone()).await,
        "preempt" => match request.prompt {
            Some(prompt) if !prompt.trim().is_empty() => {
                handle
                    .preempt(Assignment::new(prompt, request.correlation_id.clone()))
                    .await
            }
            _ => {
                return bad_request("`preempt` requires a non-empty `prompt`").into_response();
            }
        },
        other => {
            return bad_request(&format!(
                "unknown action `{other}`; expected pause, resume, stop, or preempt"
            ))
            .into_response();
        }
    };

    match result {
        Ok(()) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "ok": true,
                "worker": name,
                "action": request.action,
            })),
        )
            .into_response(),
        Err(error) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorBody {
                ok: false,
                error: error.to_string(),
            }),
        )
            .into_response(),
    }
}

fn not_found(name: &str) -> (StatusCode, Json<ErrorBody>) {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorBody {
            ok: false,
            error: format!("no worker named `{name}`"),
        }),
    )
}

/// Where a console wants to resume from.
#[derive(Debug, Deserialize)]
pub struct SinceQuery {
    /// First trace sequence number to send. Omitted means "everything
    /// retained", which is what a console opened mid-run wants.
    #[serde(default)]
    pub since: Option<u64>,
}

/// The debug console page itself.
async fn console() -> impl IntoResponse {
    Html(CONSOLE_HTML)
}

/// Live run trace as Server-Sent Events.
///
/// Backlog first, then live events, de-duplicated by sequence number: a console
/// that connects mid-run sees how the run got here, and a console that
/// reconnects after a dropped connection resumes without replaying what it
/// already printed.
///
/// SSE rather than a websocket because the traffic is one-directional and
/// EventSource reconnects on its own -- there is no second protocol to get
/// wrong, and no extra dependency in the binary.
async fn console_events(
    State(state): State<AppState>,
    Query(query): Query<SinceQuery>,
) -> axum::response::Response {
    if !state.trace.is_enabled() {
        return console_disabled().into_response();
    }

    // Subscribe *before* reading the backlog. The other order has a window in
    // which an event is published after the replay snapshot and before the
    // subscription exists -- which is the one event that explains the bug.
    let receiver = state.trace.subscribe();
    let since = query.since.unwrap_or(0);
    let backlog = state.trace.replay(since);
    let resume_from = backlog.last().map(|event| event.seq + 1).unwrap_or(since);

    let replay = futures::stream::iter(backlog.into_iter().map(|event| Ok(sse_event(&event))));
    let live = futures::stream::unfold(
        (receiver, resume_from),
        |(mut receiver, next_seq)| async move {
            loop {
                match receiver.recv().await {
                    // Already replayed: skip rather than print twice.
                    Ok(event) if event.seq < next_seq => continue,
                    Ok(event) => {
                        let seq = event.seq;
                        return Some((Ok(sse_event(&event)), (receiver, seq + 1)));
                    }
                    // A console that cannot keep up loses events; the agent is
                    // never slowed down for it. Say so in-band rather than
                    // letting the gap look like the agent stalled.
                    Err(RecvError::Lagged(skipped)) => {
                        return Some((Ok(lag_notice(skipped)), (receiver, next_seq)));
                    }
                    Err(RecvError::Closed) => return None,
                }
            }
        },
    );

    let stream: Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>> =
        Box::pin(replay.chain(live));

    // Keep-alive comments stop an idle proxy from closing a stream that is
    // merely waiting for the agent's next turn.
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

/// Polling fallback for anything that cannot hold an SSE connection open
/// (curl in a pipeline, a proxy that buffers, a browser tab that slept).
async fn console_log(
    State(state): State<AppState>,
    Query(query): Query<SinceQuery>,
) -> axum::response::Response {
    if !state.trace.is_enabled() {
        return console_disabled().into_response();
    }
    let events = state.trace.replay(query.since.unwrap_or(0));
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "ok": true,
            "instance": state.instance,
            "next_seq": state.trace.next_seq(),
            "events": events,
        })),
    )
        .into_response()
}

fn console_disabled() -> (StatusCode, Json<ErrorBody>) {
    (
        StatusCode::NOT_FOUND,
        Json(ErrorBody {
            ok: false,
            error: "run tracing is disabled (observability.console_enabled = false)".into(),
        }),
    )
}

/// One trace event on the wire. `id` lets a client resume; the payload is the
/// event verbatim, so the console can render without a second schema.
fn sse_event(event: &TraceEvent) -> Event {
    Event::default()
        .id(event.seq.to_string())
        .json_data(event)
        .unwrap_or_else(|error| {
            Event::default().data(format!(
                "{{\"kind\":\"note\",\"summary\":\"unserializable event: {error}\"}}"
            ))
        })
}

fn lag_notice(skipped: u64) -> Event {
    Event::default().data(
        serde_json::json!({
            "kind": "note",
            "seq": 0,
            "at_ms": 0,
            "run_id": "-",
            "worker": "console",
            "summary": format!("console fell behind; {skipped} event(s) dropped"),
        })
        .to_string(),
    )
}

/// Build the trigger API router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/execute", post(execute))
        .route("/", get(describe))
        .route("/workers", get(list_workers))
        .route("/workers/{name}", get(worker_status))
        .route("/workers/{name}/control", post(control))
        .route("/console", get(console))
        .route("/console/events", get(console_events))
        .route("/console/log", get(console_log))
        .with_state(state)
}

/// Every worker in this process.
async fn list_workers(State(state): State<AppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "instance": state.instance,
        "workers": state.pool.statuses().await,
    }))
}

/// Serve the trigger API until shutdown.
pub async fn serve(state: AppState, shutdown: CancellationToken) -> crate::Result<()> {
    let bind = state.config.server.api_bind.clone();
    let listener = tokio::net::TcpListener::bind(&bind).await.map_err(|e| {
        crate::MinionError::Config(format!("cannot bind API server to {bind}: {e}"))
    })?;

    info!(bind = %bind, "trigger API listening");

    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await
        .map_err(|e| crate::MinionError::Config(format!("API server failed: {e}")))
}

/// Keep the `Arc` import meaningful for downstream users of this module.
pub type SharedState = Arc<AppState>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use rig_core::completion::AssistantContent;
    use tower::ServiceExt;

    async fn post_execute(
        state: AppState,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/execute")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    async fn get(state: AppState, uri: &str) -> (StatusCode, String) {
        let response = router(state)
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    #[tokio::test]
    async fn the_console_page_is_served_from_the_binary() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let (status, body) = get(state, "/console").await;

        assert_eq!(status, StatusCode::OK);
        assert!(
            body.contains("console/events"),
            "the page wires up the stream"
        );
        // A console that needs the network to render is useless in the
        // air-gapped deployments this binary is built for.
        assert!(!body.contains("http://"), "no external assets");
        assert!(!body.contains("https://"), "no external assets");
    }

    #[tokio::test]
    async fn the_log_endpoint_replays_what_a_run_did() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text(
            "m",
            "the answer is 42",
        )));
        // The console page opens `GET /console/events` before it renders, so a
        // live subscriber is what the interactive path actually looks like.
        // F3 makes that subscriber the thing that buys the payloads.
        let _watching = state.trace.subscribe();

        let (_, body) = post_execute(state.clone(), serde_json::json!({"prompt": "ask"})).await;
        assert_eq!(body["ok"], true);

        let (status, raw) = get(state, "/console/log").await;
        assert_eq!(status, StatusCode::OK);
        let log: serde_json::Value = serde_json::from_str(&raw).unwrap();

        let kinds: Vec<&str> = log["events"]
            .as_array()
            .expect("events array")
            .iter()
            .map(|event| event["kind"].as_str().unwrap())
            .collect();
        assert!(kinds.contains(&"run_start"), "got {kinds:?}");
        assert!(kinds.contains(&"llm_request"), "got {kinds:?}");
        assert!(kinds.contains(&"llm_response"), "got {kinds:?}");
        assert!(kinds.contains(&"run_end"), "got {kinds:?}");
        assert!(
            raw.contains("the answer is 42"),
            "the completion is visible"
        );
    }

    #[tokio::test]
    async fn the_log_endpoint_keeps_the_shape_of_an_unwatched_run() {
        // The documented consequence of F3, pinned so it is a decision rather
        // than a surprise: a run nobody streamed is replayed with its summaries
        // and without its bodies. `observability.trace_detail_always = true`
        // buys the bodies back, at the CPU cost the finding measured.
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text(
            "m",
            "the answer is 42",
        )));
        post_execute(state.clone(), serde_json::json!({"prompt": "ask"})).await;

        let (status, raw) = get(state, "/console/log").await;
        assert_eq!(status, StatusCode::OK);
        let log: serde_json::Value = serde_json::from_str(&raw).unwrap();

        let events = log["events"].as_array().expect("events array");
        assert!(
            !events.is_empty(),
            "an operator must still see that the run happened, and its shape"
        );
        assert!(
            events
                .iter()
                .all(|event| event.get("detail").is_none_or(|d| d.is_null())),
            "no payload should have been rendered for an audience of nobody"
        );
    }

    #[tokio::test]
    async fn the_log_endpoint_resumes_from_a_sequence_number() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        post_execute(state.clone(), serde_json::json!({"prompt": "ask"})).await;

        let (_, raw) = get(state.clone(), "/console/log").await;
        let all: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let next = all["next_seq"].as_u64().unwrap();
        assert!(next > 0);

        let (_, raw) = get(state, &format!("/console/log?since={next}")).await;
        let tail: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert!(
            tail["events"].as_array().unwrap().is_empty(),
            "nothing has happened since"
        );
    }

    #[tokio::test]
    async fn the_stream_is_event_stream_content() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let response = router(state)
            .oneshot(
                Request::builder()
                    .uri("/console/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("router responds");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
            Some("text/event-stream")
        );
    }

    #[tokio::test]
    async fn execute_runs_the_agent_and_returns_its_output() {
        let (state, _workers) =
            AppState::started(Arc::new(ScriptedBrain::always_text("m", "task done")));
        let (status, body) = post_execute(state, serde_json::json!({"prompt": "do it"})).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ok"], true);
        assert_eq!(body["output"], "task done");
        assert_eq!(body["turns"], 1);
    }

    #[tokio::test]
    async fn correlation_id_is_echoed_back() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let (_, body) = post_execute(
            state,
            serde_json::json!({"prompt": "x", "correlation_id": "req-42"}),
        )
        .await;
        assert_eq!(body["correlation_id"], "req-42");
    }

    #[tokio::test]
    async fn empty_prompt_is_a_400_not_a_wasted_llm_call() {
        let brain = Arc::new(ScriptedBrain::always_text("m", "ok"));
        let (state, _workers) = AppState::started(brain.clone());

        let (status, body) = post_execute(state, serde_json::json!({"prompt": "   "})).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["ok"], false);
        assert_eq!(brain.call_count(), 0, "must not reach the provider");
    }

    #[tokio::test]
    async fn missing_prompt_field_is_rejected() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/execute")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"correlation_id":"x"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        // axum rejects the malformed body before the handler runs.
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[tokio::test]
    async fn a_failing_run_is_a_500_with_the_reason() {
        let (state, _workers) =
            AppState::started(Arc::new(ScriptedBrain::always_failing("m", "401 denied")));
        let (status, body) = post_execute(state, serde_json::json!({"prompt": "x"})).await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body["ok"], false);
        assert!(body["error"].as_str().unwrap().contains("401 denied"));
    }

    #[tokio::test]
    async fn background_mode_acks_immediately() {
        let (state, _workers) =
            AppState::started(Arc::new(ScriptedBrain::always_text("m", "slow result")));
        let (status, body) = post_execute(
            state.clone(),
            serde_json::json!({"prompt": "x", "background": true, "correlation_id": "bg-1"}),
        )
        .await;

        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["accepted"], true);
        assert_eq!(body["correlation_id"], "bg-1");

        // The detached run still completes and is counted.
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(state.health.snapshot_runs(), (1, 0));
    }

    #[tokio::test]
    async fn successful_runs_are_counted_for_health_reporting() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        post_execute(state.clone(), serde_json::json!({"prompt": "x"})).await;
        assert_eq!(state.health.snapshot_runs(), (1, 0));
    }

    #[tokio::test]
    async fn tool_calls_appear_in_the_response_transcript() {
        use crate::tools::registry::testing::EchoTool;

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                Ok(vec![AssistantContent::tool_call(
                    "c1",
                    "probe",
                    serde_json::json!({"x": 1}),
                )]),
                Ok(vec![AssistantContent::text("done")]),
            ],
        ));
        let mut registry = crate::tools::registry::ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("probe")));
        let (state, _workers) = AppState::started_with_tools(brain, registry);

        let (status, body) = post_execute(state, serde_json::json!({"prompt": "go"})).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["tool_calls"][0]["tool"], "probe");
        assert_eq!(body["tool_calls"][0]["ok"], true);
    }

    async fn get_path(state: AppState, path: &str) -> (StatusCode, serde_json::Value) {
        let response = router(state)
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    async fn post_path(
        state: AppState,
        path: &str,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let response = router(state)
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
        )
    }

    #[tokio::test]
    async fn root_describes_the_agent_its_models_and_its_workers() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let (status, body) = get_path(state, "/").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["instance"], "minion-test");
        assert!(body["models"].is_array(), "the catalogue must be visible");
        assert_eq!(body["workers"][0]["name"], "minion");
        assert_eq!(body["workers"][0]["state"], "idle");
    }

    #[tokio::test]
    async fn workers_can_be_listed_and_inspected_individually() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));

        let (status, body) = get_path(state.clone(), "/workers").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["workers"][0]["name"], "minion");

        let (status, body) = get_path(state.clone(), "/workers/minion").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["role"], "worker");
        assert_eq!(body["runs_completed"], 0);

        let (status, _) = get_path(state, "/workers/ghost").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn a_worker_can_be_paused_and_resumed_over_http() {
        // The operator surface for the control plane: a worker mid-incident
        // must be steerable without restarting the container.
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));

        let (status, body) = post_path(
            state.clone(),
            "/workers/minion/control",
            serde_json::json!({"action": "pause", "reason": "draining the database"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(body["ok"], true);

        // Give the worker a moment to apply the command.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let (_, status_body) = get_path(state.clone(), "/workers/minion").await;
        assert_eq!(status_body["state"], "paused");

        let (status, _) = post_path(
            state.clone(),
            "/workers/minion/control",
            serde_json::json!({"action": "resume"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED);

        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let (_, status_body) = get_path(state, "/workers/minion").await;
        assert_eq!(status_body["state"], "idle");
    }

    #[tokio::test]
    async fn preempt_requires_a_prompt() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let (status, body) = post_path(
            state,
            "/workers/minion/control",
            serde_json::json!({"action": "preempt"}),
        )
        .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("prompt"));
    }

    #[tokio::test]
    async fn an_unknown_control_action_is_rejected_with_the_valid_ones() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let (status, body) = post_path(
            state,
            "/workers/minion/control",
            serde_json::json!({"action": "explode"}),
        )
        .await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        let error = body["error"].as_str().unwrap();
        assert!(
            error.contains("pause"),
            "must list the real actions: {error}"
        );
    }

    #[tokio::test]
    async fn controlling_an_unknown_worker_is_a_404() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let (status, _) = post_path(
            state,
            "/workers/ghost/control",
            serde_json::json!({"action": "pause"}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn a_request_may_route_itself_to_a_named_worker() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));

        let (status, body) = post_execute(
            state.clone(),
            serde_json::json!({"prompt": "x", "worker": "minion"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["worker"], "minion");

        let (status, body) =
            post_execute(state, serde_json::json!({"prompt": "x", "worker": "ghost"})).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .contains("no worker matches")
        );
    }
}
