//! REST trigger: `POST /execute`.
//!
//! Two execution modes, because agent runs are slow and callers differ:
//!
//!   * synchronous (default) -- run the loop and return the full outcome. Good
//!     for a caller that wants the answer.
//!   * `"background": true` -- spawn the run and return `202 Accepted`
//!     immediately. Good for a webhook whose sender times out in 10 seconds.

use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json};
use axum::routing::{get, post};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use tracing::{info, instrument};

use crate::llm::r#loop::RunOutcome;
use crate::runtime::AppState;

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
        // Detach: the caller gets an immediate ack and the run proceeds.
        let state = state.clone();
        let correlation_id = request.correlation_id.clone();
        let prompt = request.prompt.clone();
        tokio::spawn(async move {
            let outcome =
                RunOutcome::from_result(state.agent.run(prompt).await, correlation_id.clone());
            state.health.record_run(outcome.ok);
            info!(ok = outcome.ok, ?correlation_id, "background run finished");
        });

        return (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "ok": true,
                "accepted": true,
                "correlation_id": request.correlation_id,
            })),
        )
            .into_response();
    }

    let outcome = RunOutcome::from_result(
        state.agent.run(request.prompt).await,
        request.correlation_id,
    );
    state.health.record_run(outcome.ok);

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
        "model": state.config.llm.primary_model,
        "max_turns": state.agent.max_turns(),
    }))
}

/// Build the trigger API router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/execute", post(execute))
        .route("/", get(describe))
        .with_state(state)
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

    #[tokio::test]
    async fn execute_runs_the_agent_and_returns_its_output() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "task done")));
        let (status, body) = post_execute(state, serde_json::json!({"prompt": "do it"})).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ok"], true);
        assert_eq!(body["output"], "task done");
        assert_eq!(body["turns"], 1);
    }

    #[tokio::test]
    async fn correlation_id_is_echoed_back() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "ok")));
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
        let state = AppState::for_test(brain.clone());

        let (status, body) = post_execute(state, serde_json::json!({"prompt": "   "})).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["ok"], false);
        assert_eq!(brain.call_count(), 0, "must not reach the provider");
    }

    #[tokio::test]
    async fn missing_prompt_field_is_rejected() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "ok")));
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
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_failing("m", "401 denied")));
        let (status, body) = post_execute(state, serde_json::json!({"prompt": "x"})).await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(body["ok"], false);
        assert!(body["error"].as_str().unwrap().contains("401 denied"));
    }

    #[tokio::test]
    async fn background_mode_acks_immediately() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "slow result")));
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
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "ok")));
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
        let state = AppState::for_test_with_tools(brain, registry);

        let (status, body) = post_execute(state, serde_json::json!({"prompt": "go"})).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["tool_calls"][0]["tool"], "probe");
        assert_eq!(body["tool_calls"][0]["ok"], true);
    }

    #[tokio::test]
    async fn root_describes_the_agent() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let response = router(state)
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(body["max_turns"].is_number());
    }
}
