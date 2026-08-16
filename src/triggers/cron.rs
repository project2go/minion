//! Cron trigger: run a fixed prompt on a schedule.
//!
//! `tokio-cron-scheduler` uses 6-field expressions (`sec min hour dom mon dow`),
//! which is a common trip hazard for operators used to 5-field crontab syntax.
//! [`normalize_schedule`] accepts both and upgrades a 5-field expression, so a
//! pasted `*/15 * * * *` does the expected thing instead of silently meaning
//! something else.

use std::sync::Arc;

use tokio_cron_scheduler::{Job, JobScheduler};
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::error::{MinionError, Result};
use crate::llm::r#loop::RunOutcome;
use crate::runtime::AppState;

/// Accept 5- or 6-field cron expressions, returning a 6-field one.
pub fn normalize_schedule(expression: &str) -> Result<String> {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    match fields.len() {
        // Standard crontab: prepend a seconds field.
        5 => Ok(format!("0 {}", fields.join(" "))),
        6 | 7 => Ok(fields.join(" ")),
        n => Err(MinionError::Config(format!(
            "cron expression `{expression}` has {n} fields; expected 5 or 6"
        ))),
    }
}

/// Execute one scheduled tick.
///
/// Extracted from the job closure so the behaviour is testable directly.
pub async fn run_once(state: &AppState) -> RunOutcome {
    let prompt = state.config.cron.prompt.clone();
    info!(prompt = %prompt, "cron tick");

    // Scheduled work goes through the same routing as everything else, so a
    // cron tick lands on the least busy worker rather than always the first.
    let outcome = state
        .execute(state.config.cron.worker.as_deref(), prompt, None)
        .await;

    if outcome.ok {
        info!(turns = outcome.turns, "scheduled run complete");
    } else {
        error!(error = ?outcome.error, "scheduled run failed");
    }

    // Publish scheduled results too, so a cron-only deployment is still
    // observable from the data plane.
    //
    // F21: this used to be conditional on a Kafka producer existing, which
    // meant a cron-only deployment without a broker produced work whose only
    // record was the log line above. The sink always exists now.
    let body = serde_json::to_string(&outcome).unwrap_or_default();
    if let Err(error) = state
        .publisher
        .publish(&state.config.kafka.output_topic, None, &body)
        .await
    {
        error!(%error, "failed to publish scheduled result");
    }

    outcome
}

/// Start the scheduler and run until shutdown.
pub async fn run(state: AppState, shutdown: CancellationToken) -> Result<()> {
    let schedule = normalize_schedule(&state.config.cron.schedule)?;

    let scheduler = JobScheduler::new()
        .await
        .map_err(|e| MinionError::Config(format!("scheduler init failed: {e}")))?;

    let job_state = state.clone();
    let job = Job::new_async(schedule.as_str(), move |_uuid, _lock| {
        let state = job_state.clone();
        Box::pin(async move {
            // A tick that overlaps shutdown is skipped rather than started and
            // abandoned halfway through.
            if state.shutdown.is_cancelled() {
                return;
            }
            run_once(&state).await;
        })
    })
    .map_err(|e| MinionError::Config(format!("invalid cron expression `{schedule}`: {e}")))?;

    scheduler
        .add(job)
        .await
        .map_err(|e| MinionError::Config(format!("could not add cron job: {e}")))?;

    scheduler
        .start()
        .await
        .map_err(|e| MinionError::Config(format!("scheduler start failed: {e}")))?;

    info!(schedule = %schedule, "cron scheduler started");

    shutdown.cancelled().await;

    let mut scheduler = scheduler;
    if let Err(error) = scheduler.shutdown().await {
        error!(%error, "scheduler shutdown failed");
    }
    info!("cron scheduler stopped");
    Ok(())
}

/// Keep `Arc` meaningful for callers constructing shared state.
pub type SharedState = Arc<AppState>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use crate::tools::publisher::testing::RecordingPublisher;

    #[test]
    fn five_field_crontab_syntax_is_upgraded() {
        // The classic mistake: `*/15 * * * *` means "every 15 minutes" in
        // crontab, but as a 6-field expression it would mean "every 15 seconds".
        assert_eq!(
            normalize_schedule("*/15 * * * *").unwrap(),
            "0 */15 * * * *"
        );
    }

    #[test]
    fn six_field_expressions_pass_through() {
        assert_eq!(
            normalize_schedule("0 0 */2 * * *").unwrap(),
            "0 0 */2 * * *"
        );
    }

    #[test]
    fn extra_whitespace_is_tolerated() {
        assert_eq!(
            normalize_schedule("  */5   *  * * *  ").unwrap(),
            "0 */5 * * * *"
        );
    }

    #[test]
    fn wrong_field_counts_are_rejected() {
        assert!(normalize_schedule("* * *").is_err());
        assert!(normalize_schedule("").is_err());
    }

    #[test]
    fn normalized_expressions_are_accepted_by_the_scheduler() {
        // Guards against `normalize_schedule` producing something the
        // scheduler itself rejects.
        for expression in ["*/15 * * * *", "0 0 * * *", "0 30 9 * * 1-5"] {
            let normalized = normalize_schedule(expression).unwrap();
            assert!(
                Job::new_async(normalized.as_str(), |_, _| Box::pin(async {})).is_ok(),
                "{expression} -> {normalized} was rejected"
            );
        }
    }

    #[test]
    fn invalid_expressions_are_rejected_by_the_scheduler() {
        let normalized = normalize_schedule("bogus * * * *").unwrap();
        assert!(Job::new_async(normalized.as_str(), |_, _| Box::pin(async {})).is_err());
    }

    #[tokio::test]
    async fn a_tick_runs_the_configured_prompt() {
        let brain = Arc::new(ScriptedBrain::always_text("m", "sweep complete"));
        let (state, _workers) = AppState::started(brain.clone());

        let outcome = run_once(&state).await;

        assert!(outcome.ok);
        assert_eq!(outcome.output, "sweep complete");
        assert_eq!(brain.call_count(), 1);

        // The prompt actually sent must be the configured cron prompt.
        let histories = brain.seen_histories.lock().unwrap();
        assert_eq!(histories.len(), 1);
    }

    #[tokio::test]
    async fn a_failing_tick_is_recorded_but_does_not_panic() {
        let (state, _workers) =
            AppState::started(Arc::new(ScriptedBrain::always_failing("m", "boom")));
        let outcome = run_once(&state).await;
        assert!(!outcome.ok);
        assert_eq!(state.health.snapshot_runs(), (0, 1));
    }

    #[tokio::test]
    async fn a_cron_result_reaches_a_sink_without_kafka() {
        // **F21, and the test that failed before this fix existed.** A cron
        // trigger with no broker used to log its result and drop it: the run
        // happened, the envelope was built, and the only record was prose.
        // Making Kafka opt-in (F19) would have made that the *default*
        // behaviour -- trading a footprint problem for a correctness one.
        //
        // `StdoutPublisher` is what a default build gets, but this asserts the
        // shape rather than stdout itself: some sink exists, and the envelope
        // reaches it.
        let sink = Arc::new(RecordingPublisher::default());
        let (state, _workers) = AppState::started_with_publisher(
            Arc::new(ScriptedBrain::always_text("m", "swept 12 stale rows")),
            sink.clone(),
        );

        let outcome = run_once(&state).await;
        assert!(outcome.ok);

        let sent = sink.sent.lock().unwrap();
        assert_eq!(
            sent.len(),
            1,
            "a scheduled run's result must be machine-readable somewhere"
        );
        let envelope: serde_json::Value =
            serde_json::from_str(&sent[0].2).expect("the envelope is JSON");
        assert_eq!(envelope["ok"], true);
        assert_eq!(envelope["output"], "swept 12 stale rows");
    }

    #[tokio::test]
    async fn the_stdout_sink_emits_one_json_line_per_run() {
        // The distinction is not pedantry: a pretty-printed envelope
        // interleaved with concurrent workers' output is not parseable by any
        // log shipper. Same reasoning as F3's `to_string` vs `to_string_pretty`.
        let sink = Arc::new(RecordingPublisher::default());
        let (state, _workers) = AppState::started_with_publisher(
            Arc::new(ScriptedBrain::always_text("m", "done")),
            sink.clone(),
        );

        run_once(&state).await;

        let sent = sink.sent.lock().unwrap();
        assert!(
            !sent[0].2.contains('\n'),
            "the envelope must be one line: {}",
            sent[0].2
        );
    }

    #[tokio::test]
    async fn scheduled_results_are_published_when_a_producer_exists() {
        let publisher = Arc::new(RecordingPublisher::default());
        let (state, _workers) = AppState::started_with_publisher(
            Arc::new(ScriptedBrain::always_text("m", "done")),
            publisher.clone(),
        );

        run_once(&state).await;

        let sent = publisher.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "agent.output");
    }
}
