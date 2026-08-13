//! Liveness, readiness, heartbeat, and graceful shutdown.
//!
//! Liveness and readiness are deliberately different questions:
//!
//!   * `/healthz` answers "is this process alive?" -- it returns 200 as soon as
//!     the server is up. A failing liveness probe means *restart me*.
//!   * `/readyz` answers "should traffic be routed here?" -- it stays 503 until
//!     the agent has finished wiring up its brain and tools, and flips back to
//!     503 the moment shutdown begins. That draining behaviour is what stops a
//!     terminating pod from being handed new work.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json};
use axum::routing::get;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

/// Process-wide health state, shared with every trigger.
pub struct HealthState {
    ready: AtomicBool,
    draining: AtomicBool,
    started: Instant,
    service_name: String,
    /// Number of agent runs completed, surfaced on the health endpoints so an
    /// operator can tell a wedged agent from a merely idle one.
    runs_completed: AtomicU64,
    runs_failed: AtomicU64,
}

impl HealthState {
    pub fn new(service_name: impl Into<String>) -> Arc<Self> {
        Arc::new(Self {
            ready: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            started: Instant::now(),
            service_name: service_name.into(),
            runs_completed: AtomicU64::new(0),
            runs_failed: AtomicU64::new(0),
        })
    }

    /// Mark the agent as able to accept work.
    pub fn set_ready(&self) {
        self.ready.store(true, Ordering::SeqCst);
    }

    /// Begin draining: readiness fails immediately, liveness keeps passing.
    pub fn begin_drain(&self) {
        self.draining.store(true, Ordering::SeqCst);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst) && !self.draining.load(Ordering::SeqCst)
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    pub fn record_run(&self, ok: bool) {
        if ok {
            self.runs_completed.fetch_add(1, Ordering::Relaxed);
        } else {
            self.runs_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `(completed, failed)` run counts. Used by tests and by operators
    /// reading the health payload.
    pub fn snapshot_runs(&self) -> (u64, u64) {
        (
            self.runs_completed.load(Ordering::Relaxed),
            self.runs_failed.load(Ordering::Relaxed),
        )
    }

    pub fn uptime(&self) -> Duration {
        self.started.elapsed()
    }

    fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "service": self.service_name,
            "uptime_secs": self.uptime().as_secs(),
            "ready": self.is_ready(),
            "draining": self.is_draining(),
            "runs_completed": self.runs_completed.load(Ordering::Relaxed),
            "runs_failed": self.runs_failed.load(Ordering::Relaxed),
        })
    }
}

async fn healthz(State(state): State<Arc<HealthState>>) -> impl IntoResponse {
    // Liveness must not depend on readiness: a process that is alive but not
    // yet ready should be waited for, not killed and restarted forever.
    (StatusCode::OK, Json(state.snapshot()))
}

async fn readyz(State(state): State<Arc<HealthState>>) -> impl IntoResponse {
    let code = if state.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, Json(state.snapshot()))
}

/// Build the health router.
pub fn router(state: Arc<HealthState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(state)
}

/// Run the health server until `shutdown` is cancelled.
pub async fn serve(
    bind: &str,
    state: Arc<HealthState>,
    shutdown: CancellationToken,
) -> crate::Result<()> {
    let listener = tokio::net::TcpListener::bind(bind).await.map_err(|e| {
        crate::MinionError::Config(format!("cannot bind health server to {bind}: {e}"))
    })?;

    info!(bind, "health server listening");

    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move { shutdown.cancelled().await })
        .await
        .map_err(|e| crate::MinionError::Config(format!("health server failed: {e}")))
}

/// Periodic proof-of-life.
///
/// Logs at `info` every `period`, and optionally publishes the same payload to
/// a Kafka monitor topic so liveness is observable from the data plane rather
/// than only from log scraping.
pub async fn heartbeat(
    state: Arc<HealthState>,
    period: Duration,
    publisher: Option<(Arc<dyn crate::tools::kafka::EventPublisher>, String)>,
    shutdown: CancellationToken,
) {
    let mut ticker = tokio::time::interval(period);
    // If the process stalls, fire once on recovery rather than replaying every
    // missed tick in a burst.
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // `interval` fires immediately; consume that tick so the first heartbeat
    // lands one period in, not at t=0 alongside the startup logs.
    ticker.tick().await;

    loop {
        tokio::select! {
            _ = ticker.tick() => {
                let snapshot = state.snapshot();
                info!(target: "heartbeat", heartbeat = %snapshot, "alive");

                if let Some((publisher, topic)) = &publisher
                    && let Err(error) = publisher.publish(topic, None, &snapshot.to_string()).await
                {
                    // A monitoring failure must never take down the agent.
                    error!(%error, topic, "failed to publish heartbeat");
                }
            }
            _ = shutdown.cancelled() => {
                info!("heartbeat stopping");
                return;
            }
        }
    }
}

/// Resolve when the process receives SIGINT or SIGTERM.
///
/// SIGTERM is what Kubernetes and Docker actually send; handling only SIGINT
/// would mean every rollout ends in a SIGKILL after the grace period.
pub async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            error!(%error, "failed to install SIGINT handler");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(error) => error!(%error, "failed to install SIGTERM handler"),
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => info!("received SIGINT"),
        _ = terminate => info!("received SIGTERM"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    async fn get_path(state: Arc<HealthState>, path: &str) -> (StatusCode, serde_json::Value) {
        let response = router(state)
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .expect("router responds");
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    #[tokio::test]
    async fn healthz_is_ok_even_before_the_agent_is_ready() {
        // Otherwise Kubernetes restarts the pod during a slow startup.
        let state = HealthState::new("minion");
        let (status, body) = get_path(state, "/healthz").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ready"], false);
    }

    #[tokio::test]
    async fn readyz_is_unavailable_until_wiring_completes() {
        let state = HealthState::new("minion");
        let (status, _) = get_path(state.clone(), "/readyz").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

        state.set_ready();
        let (status, body) = get_path(state, "/readyz").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["ready"], true);
    }

    #[tokio::test]
    async fn draining_fails_readiness_but_keeps_liveness() {
        // This combination is what drains traffic without triggering a restart.
        let state = HealthState::new("minion");
        state.set_ready();
        state.begin_drain();

        let (ready_status, _) = get_path(state.clone(), "/readyz").await;
        let (live_status, body) = get_path(state, "/healthz").await;

        assert_eq!(ready_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(live_status, StatusCode::OK);
        assert_eq!(body["draining"], true);
    }

    #[tokio::test]
    async fn run_counters_are_reported() {
        let state = HealthState::new("minion");
        state.record_run(true);
        state.record_run(true);
        state.record_run(false);

        let (_, body) = get_path(state, "/healthz").await;
        assert_eq!(body["runs_completed"], 2);
        assert_eq!(body["runs_failed"], 1);
    }

    #[tokio::test]
    async fn unknown_paths_are_404() {
        let state = HealthState::new("minion");
        let (status, _) = get_path(state, "/metrics").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_publishes_on_each_period_and_stops_on_shutdown() {
        use crate::tools::kafka::testing::RecordingPublisher;

        let state = HealthState::new("minion");
        let publisher = Arc::new(RecordingPublisher::default());
        let shutdown = CancellationToken::new();

        let handle = tokio::spawn(heartbeat(
            state,
            Duration::from_secs(60),
            Some((publisher.clone(), "monitor".to_string())),
            shutdown.clone(),
        ));

        // Let the task reach its first `tick()` await before touching the clock.
        tokio::task::yield_now().await;

        // Advance one period at a time. `MissedTickBehavior::Delay` collapses a
        // single large jump into one tick, so stepping is what actually
        // exercises the repeat behaviour.
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(60)).await;
            tokio::task::yield_now().await;
        }

        shutdown.cancel();
        handle.await.expect("heartbeat task exits cleanly");

        let sent = publisher.sent.lock().unwrap();
        assert_eq!(
            sent.len(),
            3,
            "expected one heartbeat per 60s period across 3 periods"
        );
        assert_eq!(sent[0].0, "monitor");
        let payload: serde_json::Value = serde_json::from_str(&sent[0].2).unwrap();
        assert_eq!(payload["service"], "minion");
    }

    #[tokio::test(start_paused = true)]
    async fn heartbeat_survives_a_failing_publisher() {
        // A broken monitoring topic must not kill the agent.
        use crate::tools::kafka::testing::RecordingPublisher;

        let state = HealthState::new("minion");
        let publisher = Arc::new(RecordingPublisher::failing());
        let shutdown = CancellationToken::new();

        let handle = tokio::spawn(heartbeat(
            state,
            Duration::from_secs(10),
            Some((publisher, "monitor".to_string())),
            shutdown.clone(),
        ));

        tokio::task::yield_now().await;
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(10)).await;
            tokio::task::yield_now().await;
        }
        assert!(!handle.is_finished(), "heartbeat must still be running");

        shutdown.cancel();
        handle.await.expect("exits cleanly");
    }
}
