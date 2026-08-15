//! Keeping the provider boundary from wedging the agent.
//!
//! The failure this module exists for is not "the model returned an error" --
//! that is ordinary, and the loop handles it. It is the *silent* failure: a
//! socket that stays open forever behind a load balancer that has already
//! forgotten the connection. Without a deadline, one such call parks an agent
//! for as long as the process lives, holding its conversation history, its
//! queue slot, and its concurrency permit. A fleet dies one wedged worker at a
//! time, and every health check keeps saying it is fine.
//!
//! So three layers wrap every completion, in this order:
//!
//!   1. **Timeout** -- nothing waits forever.
//!   2. **Retry with capped exponential backoff** -- but only for failures that
//!      could plausibly succeed on a second attempt.
//!   3. **Circuit breaker** -- once an endpoint has failed repeatedly, stop
//!      paying the timeout on every subsequent call and fail fast instead.
//!
//! The breaker is what turns a provider outage from a slow, expensive stall
//! into an immediate, legible error the caller can act on.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use rig_core::completion::AssistantContent;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::config::ResilienceConfig;
use crate::error::{MinionError, Result};
use crate::llm::engine::{Brain, BrainRequest};

/// Circuit breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    /// Calls flow normally.
    Closed,
    /// Calls are refused without being attempted.
    Open,
    /// One probe call is allowed through to test recovery.
    HalfOpen,
}

/// A consecutive-failure circuit breaker.
///
/// Deliberately counts *consecutive* failures rather than a rate: an agent
/// makes few, slow, expensive calls, so a rate window would either need a long
/// memory or would trip on noise. Five failures in a row is unambiguous.
#[derive(Debug)]
pub struct CircuitBreaker {
    threshold: u32,
    cooldown: Duration,
    consecutive_failures: AtomicU32,
    /// When the breaker may next admit a probe. `None` means it is closed.
    open_until: Mutex<Option<Instant>>,
}

impl CircuitBreaker {
    /// `threshold == 0` disables breaking entirely.
    pub fn new(threshold: u32, cooldown: Duration) -> Self {
        Self {
            threshold,
            cooldown,
            consecutive_failures: AtomicU32::new(0),
            open_until: Mutex::new(None),
        }
    }

    pub fn from_config(config: &ResilienceConfig) -> Self {
        Self::new(
            config.breaker_threshold,
            Duration::from_secs(config.breaker_cooldown_secs),
        )
    }

    pub fn failures(&self) -> u32 {
        self.consecutive_failures.load(Ordering::Relaxed)
    }

    /// Current state, resolving an elapsed cooldown to `HalfOpen`.
    pub async fn state(&self) -> BreakerState {
        if self.threshold == 0 {
            return BreakerState::Closed;
        }
        match *self.open_until.lock().await {
            None => BreakerState::Closed,
            Some(until) if Instant::now() >= until => BreakerState::HalfOpen,
            Some(_) => BreakerState::Open,
        }
    }

    /// Ask permission to make a call.
    ///
    /// `Err` carries how long the caller should wait, so the refusal is
    /// actionable rather than merely negative.
    pub async fn admit(&self, model: &str) -> Result<()> {
        if self.threshold == 0 {
            return Ok(());
        }
        let open_until = *self.open_until.lock().await;
        match open_until {
            Some(until) if Instant::now() < until => Err(MinionError::CircuitOpen {
                model: model.to_string(),
                consecutive_failures: self.failures(),
                retry_in_secs: (until - Instant::now()).as_secs().max(1),
            }),
            // Closed, or cooled down and ready for a probe.
            _ => Ok(()),
        }
    }

    /// Record a success: the endpoint is healthy again.
    pub async fn record_success(&self) {
        let previous = self.consecutive_failures.swap(0, Ordering::Relaxed);
        let mut open_until = self.open_until.lock().await;
        if open_until.is_some() {
            info!(
                after_failures = previous,
                "provider recovered; circuit closed"
            );
        }
        *open_until = None;
    }

    /// Record a failure, opening the breaker once the threshold is reached.
    pub async fn record_failure(&self) {
        if self.threshold == 0 {
            return;
        }
        let failures = self.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1;
        if failures >= self.threshold {
            let mut open_until = self.open_until.lock().await;
            // Re-arm on every failure at or past the threshold, so a failing
            // probe restarts the cooldown instead of admitting a call per tick.
            *open_until = Some(Instant::now() + self.cooldown);
            warn!(
                failures,
                cooldown_secs = self.cooldown.as_secs(),
                "provider circuit opened"
            );
        }
    }
}

/// A [`Brain`] that cannot hang, retries what is worth retrying, and stops
/// hammering an endpoint that is down.
pub struct ResilientBrain {
    inner: Arc<dyn Brain>,
    timeout: Duration,
    max_retries: u32,
    backoff: Duration,
    backoff_max: Duration,
    breaker: Arc<CircuitBreaker>,
}

impl ResilientBrain {
    pub fn new(inner: Arc<dyn Brain>, config: &ResilienceConfig) -> Self {
        Self {
            inner,
            timeout: config.llm_timeout(),
            max_retries: config.llm_max_retries,
            backoff: Duration::from_millis(config.llm_backoff_ms),
            backoff_max: Duration::from_millis(config.llm_backoff_max_ms),
            breaker: Arc::new(CircuitBreaker::from_config(config)),
        }
    }

    /// Share one breaker across several brains (e.g. every model on the same
    /// gateway), so one endpoint's outage is learned once rather than N times.
    pub fn with_breaker(mut self, breaker: Arc<CircuitBreaker>) -> Self {
        self.breaker = breaker;
        self
    }

    pub fn breaker(&self) -> &Arc<CircuitBreaker> {
        &self.breaker
    }

    /// Backoff before attempt `attempt` (1-based), doubling and capped.
    fn backoff_for(&self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(16);
        let scaled = self.backoff.saturating_mul(1u32 << shift);
        scaled.min(self.backoff_max)
    }
}

#[async_trait]
impl Brain for ResilientBrain {
    fn model_name(&self) -> &str {
        self.inner.model_name()
    }

    async fn complete(&self, request: BrainRequest<'_>) -> Result<Vec<AssistantContent>> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            self.breaker.admit(self.model_name()).await?;

            let outcome = match tokio::time::timeout(
                self.timeout,
                self.inner.complete(request.clone()),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(MinionError::Timeout {
                    operation: format!("completion on `{}`", self.model_name()),
                    seconds: self.timeout.as_secs(),
                }),
            };

            let error = match outcome {
                Ok(content) => {
                    self.breaker.record_success().await;
                    return Ok(content);
                }
                Err(error) => error,
            };

            self.breaker.record_failure().await;

            // Out of budget, or the failure will repeat identically.
            if attempt > self.max_retries || !error.is_transient() {
                if attempt > 1 {
                    warn!(
                        attempts = attempt,
                        %error,
                        model = self.model_name(),
                        "giving up on provider"
                    );
                }
                return Err(error);
            }

            let delay = self.backoff_for(attempt);
            debug!(
                attempt,
                delay_ms = delay.as_millis() as u64,
                %error,
                model = self.model_name(),
                "transient provider failure; retrying"
            );
            tokio::time::sleep(delay).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use rig_core::completion::{Message, ToolDefinition};
    use std::sync::atomic::AtomicUsize;

    fn config() -> ResilienceConfig {
        ResilienceConfig::default()
    }

    fn history() -> Vec<Message> {
        vec![Message::user("hi")]
    }

    fn request<'a>(history: &'a [Message], tools: &'a [ToolDefinition]) -> BrainRequest<'a> {
        BrainRequest {
            preamble: "sys",
            history,
            tools,
            temperature: None,
            max_tokens: None,
        }
    }

    /// A brain that never returns, which is the failure mode this module exists
    /// to contain.
    struct HangingBrain;

    #[async_trait]
    impl Brain for HangingBrain {
        fn model_name(&self) -> &str {
            "hanging"
        }
        async fn complete(&self, _: BrainRequest<'_>) -> Result<Vec<AssistantContent>> {
            std::future::pending().await
        }
    }

    /// Fails a fixed number of times, then succeeds.
    struct FlakyBrain {
        failures_left: AtomicUsize,
        message: String,
        calls: AtomicUsize,
    }

    impl FlakyBrain {
        fn new(failures: usize, message: &str) -> Self {
            Self {
                failures_left: AtomicUsize::new(failures),
                message: message.to_string(),
                calls: AtomicUsize::new(0),
            }
        }
        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl Brain for FlakyBrain {
        fn model_name(&self) -> &str {
            "flaky"
        }
        async fn complete(&self, _: BrainRequest<'_>) -> Result<Vec<AssistantContent>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self
                .failures_left
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                Err(MinionError::Llm(self.message.clone()))
            } else {
                Ok(vec![AssistantContent::text("recovered")])
            }
        }
    }

    // -----------------------------------------------------------------
    // Timeout
    // -----------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn a_hanging_provider_is_cut_off_instead_of_wedging_the_agent() {
        let mut cfg = config();
        cfg.llm_timeout_secs = 30;
        cfg.llm_max_retries = 0;
        let brain = ResilientBrain::new(Arc::new(HangingBrain), &cfg);

        let history = history();
        let err = brain
            .complete(request(&history, &[]))
            .await
            .expect_err("must not wait forever");

        assert!(
            matches!(err, MinionError::Timeout { seconds: 30, .. }),
            "{err}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_timeout_is_retried_within_budget() {
        let mut cfg = config();
        cfg.llm_timeout_secs = 5;
        cfg.llm_max_retries = 1;
        cfg.breaker_threshold = 0;
        let brain = ResilientBrain::new(Arc::new(HangingBrain), &cfg);

        let history = history();
        let started = Instant::now();
        let err = brain
            .complete(request(&history, &[]))
            .await
            .expect_err("times out");

        assert!(matches!(err, MinionError::Timeout { .. }));
        // Two attempts of 5s, plus one backoff -- proof the retry happened
        // rather than the first failure being returned directly.
        assert!(
            started.elapsed() >= Duration::from_secs(10),
            "elapsed {:?}",
            started.elapsed()
        );
    }

    // -----------------------------------------------------------------
    // Retry
    // -----------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn a_transient_failure_is_retried_and_recovers() {
        let flaky = Arc::new(FlakyBrain::new(2, "503 upstream unavailable"));
        let mut cfg = config();
        cfg.llm_max_retries = 3;
        let brain = ResilientBrain::new(flaky.clone(), &cfg);

        let history = history();
        let out = brain
            .complete(request(&history, &[]))
            .await
            .expect("recovers");

        assert!(matches!(out[0], AssistantContent::Text(_)));
        assert_eq!(flaky.calls(), 3, "two failures, then success");
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanent_failure_is_not_retried() {
        // Retrying a 401 just multiplies the latency of a broken deploy.
        let flaky = Arc::new(FlakyBrain::new(5, "401 unauthorized"));
        let mut cfg = config();
        cfg.llm_max_retries = 3;
        let brain = ResilientBrain::new(flaky.clone(), &cfg);

        let history = history();
        let err = brain
            .complete(request(&history, &[]))
            .await
            .expect_err("fails");

        assert!(err.to_string().contains("401"));
        assert_eq!(flaky.calls(), 1, "exactly one attempt");
    }

    #[tokio::test(start_paused = true)]
    async fn the_retry_budget_is_finite() {
        let flaky = Arc::new(FlakyBrain::new(100, "503 unavailable"));
        let mut cfg = config();
        cfg.llm_max_retries = 2;
        cfg.breaker_threshold = 0;
        let brain = ResilientBrain::new(flaky.clone(), &cfg);

        let history = history();
        assert!(brain.complete(request(&history, &[])).await.is_err());
        assert_eq!(flaky.calls(), 3, "one attempt plus two retries");
    }

    #[test]
    fn backoff_doubles_and_is_capped() {
        // Uncapped doubling turns a long outage into a multi-minute sleep
        // inside a request that someone is waiting on.
        let mut cfg = config();
        cfg.llm_backoff_ms = 500;
        cfg.llm_backoff_max_ms = 2_000;
        let brain = ResilientBrain::new(Arc::new(ScriptedBrain::always_text("m", "x")), &cfg);

        assert_eq!(brain.backoff_for(1), Duration::from_millis(500));
        assert_eq!(brain.backoff_for(2), Duration::from_millis(1_000));
        assert_eq!(brain.backoff_for(3), Duration::from_millis(2_000));
        assert_eq!(brain.backoff_for(9), Duration::from_millis(2_000), "capped");
    }

    #[tokio::test]
    async fn a_healthy_provider_is_called_exactly_once() {
        let inner = Arc::new(ScriptedBrain::always_text("m", "fine"));
        let brain = ResilientBrain::new(inner.clone(), &config());

        let history = history();
        brain
            .complete(request(&history, &[]))
            .await
            .expect("succeeds");

        assert_eq!(inner.call_count(), 1, "no speculative retries");
        assert_eq!(brain.model_name(), "m", "the wrapper is transparent");
    }

    // -----------------------------------------------------------------
    // Circuit breaker
    // -----------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn the_breaker_opens_after_consecutive_failures() {
        let breaker = CircuitBreaker::new(3, Duration::from_secs(30));
        assert_eq!(breaker.state().await, BreakerState::Closed);

        breaker.record_failure().await;
        breaker.record_failure().await;
        assert_eq!(
            breaker.state().await,
            BreakerState::Closed,
            "under threshold"
        );
        assert!(breaker.admit("m").await.is_ok());

        breaker.record_failure().await;
        assert_eq!(breaker.state().await, BreakerState::Open);

        let err = breaker.admit("m").await.expect_err("refused");
        assert!(matches!(err, MinionError::CircuitOpen { .. }));
        assert!(err.to_string().contains("retry in"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_success_resets_the_failure_count() {
        let breaker = CircuitBreaker::new(3, Duration::from_secs(30));
        breaker.record_failure().await;
        breaker.record_failure().await;
        breaker.record_success().await;
        assert_eq!(breaker.failures(), 0);

        breaker.record_failure().await;
        breaker.record_failure().await;
        assert_eq!(
            breaker.state().await,
            BreakerState::Closed,
            "the count restarted, so two failures must not trip a threshold of three"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_breaker_half_opens_after_the_cooldown() {
        let breaker = CircuitBreaker::new(1, Duration::from_secs(30));
        breaker.record_failure().await;
        assert!(breaker.admit("m").await.is_err());

        tokio::time::advance(Duration::from_secs(31)).await;

        assert_eq!(breaker.state().await, BreakerState::HalfOpen);
        assert!(breaker.admit("m").await.is_ok(), "one probe is allowed");

        breaker.record_success().await;
        assert_eq!(breaker.state().await, BreakerState::Closed);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_probe_re_arms_the_cooldown() {
        // Otherwise every subsequent call gets admitted while the endpoint is
        // still down, and the breaker stops protecting anything.
        let breaker = CircuitBreaker::new(1, Duration::from_secs(30));
        breaker.record_failure().await;
        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(breaker.admit("m").await.is_ok());

        breaker.record_failure().await;
        assert_eq!(breaker.state().await, BreakerState::Open);
        assert!(breaker.admit("m").await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_threshold_disables_breaking() {
        let breaker = CircuitBreaker::new(0, Duration::from_secs(30));
        for _ in 0..100 {
            breaker.record_failure().await;
        }
        assert_eq!(breaker.state().await, BreakerState::Closed);
        assert!(breaker.admit("m").await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn an_open_breaker_fails_fast_instead_of_paying_the_timeout() {
        // The point of the breaker: during an outage, calls must stop costing
        // a full timeout each.
        let mut cfg = config();
        cfg.llm_timeout_secs = 60;
        cfg.llm_max_retries = 0;
        cfg.breaker_threshold = 1;
        cfg.breaker_cooldown_secs = 300;
        let brain = ResilientBrain::new(Arc::new(HangingBrain), &cfg);

        let history = history();
        // First call pays the timeout and trips the breaker.
        assert!(brain.complete(request(&history, &[])).await.is_err());

        let started = Instant::now();
        let err = brain
            .complete(request(&history, &[]))
            .await
            .expect_err("refused");

        assert!(matches!(err, MinionError::CircuitOpen { .. }), "{err}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the refusal must be immediate, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_shared_breaker_learns_an_outage_once_for_every_model_on_it() {
        // Models behind one gateway share a failure domain; making each of them
        // discover the outage separately multiplies the stall by N.
        let mut cfg = config();
        cfg.breaker_threshold = 1;
        cfg.breaker_cooldown_secs = 60;
        cfg.llm_max_retries = 0;

        let shared = Arc::new(CircuitBreaker::from_config(&cfg));
        let a = ResilientBrain::new(
            Arc::new(ScriptedBrain::always_failing("a", "503 unavailable")),
            &cfg,
        )
        .with_breaker(Arc::clone(&shared));
        let b = ResilientBrain::new(Arc::new(ScriptedBrain::always_text("b", "fine")), &cfg)
            .with_breaker(Arc::clone(&shared));

        let history = history();
        assert!(a.complete(request(&history, &[])).await.is_err());

        let err = b
            .complete(request(&history, &[]))
            .await
            .expect_err("the shared breaker is open");
        assert!(matches!(err, MinionError::CircuitOpen { .. }));
    }
}
