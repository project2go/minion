//! Kafka trigger: consume tasks, run the agent, publish results.
//!
//! The consumer loop itself is thin. All the interesting behaviour lives in
//! [`handle_payload`], which is a plain async function over `AppState` -- so
//! the payload contract, correlation, error envelopes, and result publishing
//! are all unit tested without a broker.
//!
//! Offsets are committed *after* the result is published. That makes the
//! pipeline at-least-once: a crash mid-run replays the message rather than
//! silently dropping the task. Agent runs are not idempotent, so this is a
//! deliberate trade -- duplicate work is recoverable, lost work is not.

use std::sync::Arc;

use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::error::{MinionError, Result};
use crate::llm::r#loop::RunOutcome;
use crate::runtime::AppState;

/// The structured message shape the trigger understands.
///
/// A payload that is not this shape is not an error -- it is treated as a raw
/// task description. That means the agent works with existing plain-text topics
/// without demanding every producer be rewritten.
#[derive(Debug, Deserialize)]
struct TaskMessage {
    prompt: String,
    #[serde(default)]
    correlation_id: Option<String>,
    /// Optional routing: a worker name or `role:<role>`.
    #[serde(default)]
    worker: Option<String>,
}

/// A task as it arrived on the topic.
#[derive(Debug, PartialEq, Eq)]
pub struct ParsedTask {
    pub prompt: String,
    pub correlation_id: Option<String>,
    pub worker: Option<String>,
}

/// Turn a raw Kafka payload into a task.
pub fn parse_payload(payload: &str) -> ParsedTask {
    match serde_json::from_str::<TaskMessage>(payload) {
        Ok(message) => ParsedTask {
            prompt: message.prompt,
            correlation_id: message.correlation_id,
            worker: message.worker,
        },
        Err(_) => ParsedTask {
            prompt: payload.to_string(),
            correlation_id: None,
            worker: None,
        },
    }
}

/// Run one message end to end: parse, execute, publish.
///
/// Returns the outcome so the caller can decide whether to commit.
pub async fn handle_payload(state: &AppState, payload: &str, key: Option<&str>) -> RunOutcome {
    let ParsedTask {
        prompt,
        correlation_id,
        worker: target,
    } = parse_payload(payload);
    // A message key is a perfectly good correlation id when the body has none.
    let correlation_id = correlation_id.or_else(|| key.map(str::to_string));

    if prompt.trim().is_empty() {
        return RunOutcome::from_result(
            Err(MinionError::Llm("received an empty task payload".into())),
            correlation_id,
        );
    }

    let outcome = state
        .execute(target.as_deref(), prompt, correlation_id)
        .await;

    // Publish the result -- including failures, so a downstream consumer sees
    // every task resolve one way or the other rather than waiting forever.
    if let Some(publisher) = &state.publisher {
        let topic = &state.config.kafka.output_topic;
        let body = serde_json::to_string(&outcome)
            .unwrap_or_else(|e| format!(r#"{{"ok":false,"error":"encode failed: {e}"}}"#));

        if let Err(error) = publisher
            .publish(topic, outcome.correlation_id.as_deref(), &body)
            .await
        {
            error!(%error, topic, "failed to publish agent result");
        }
    }

    outcome
}

/// Build the consumer.
fn build_consumer(state: &AppState) -> Result<StreamConsumer> {
    let config = &state.config.kafka;
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", &config.group_id)
        // Manual commits: see the at-least-once note at the top of the module.
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "45000");

    for (key, value) in &config.extra {
        client.set(key, value);
    }

    let consumer: StreamConsumer = client
        .create()
        .map_err(|e| MinionError::Kafka(format!("consumer init failed: {e}")))?;

    consumer
        .subscribe(&[config.input_topic.as_str()])
        .map_err(|e| MinionError::Kafka(format!("subscribe failed: {e}")))?;

    Ok(consumer)
}

/// Consume until shutdown, draining in-flight work first.
pub async fn run(state: AppState, shutdown: CancellationToken) -> Result<()> {
    let consumer = Arc::new(build_consumer(&state)?);
    info!(
        topic = %state.config.kafka.input_topic,
        group = %state.config.kafka.group_id,
        "kafka consumer started"
    );

    loop {
        tokio::select! {
            // Biased so that a pending shutdown wins over an available message;
            // otherwise a busy topic could starve the shutdown branch.
            biased;

            _ = shutdown.cancelled() => {
                info!("kafka consumer draining");
                break;
            }

            message = consumer.recv() => {
                let message = match message {
                    Ok(message) => message,
                    Err(error) => {
                        // Transport hiccups are normal; librdkafka reconnects.
                        warn!(%error, "kafka receive error");
                        continue;
                    }
                };

                let payload = match message.payload_view::<str>() {
                    Some(Ok(payload)) => payload.to_string(),
                    Some(Err(error)) => {
                        warn!(%error, "skipping non-utf8 payload");
                        let _ = consumer.commit_message(&message, CommitMode::Async);
                        continue;
                    }
                    None => {
                        warn!("skipping empty payload");
                        let _ = consumer.commit_message(&message, CommitMode::Async);
                        continue;
                    }
                };

                let key = message
                    .key()
                    .and_then(|k| std::str::from_utf8(k).ok())
                    .map(str::to_string);

                let outcome = handle_payload(&state, &payload, key.as_deref()).await;
                info!(
                    ok = outcome.ok,
                    turns = outcome.turns,
                    correlation_id = ?outcome.correlation_id,
                    "processed kafka task"
                );

                // Commit regardless of agent success: the result (including the
                // failure envelope) has already been published, so replaying
                // would duplicate work without adding information.
                if let Err(error) = consumer.commit_message(&message, CommitMode::Async) {
                    warn!(%error, "failed to commit offset");
                }
            }
        }
    }

    // Best-effort synchronous commit of whatever we finished before draining.
    if let Err(error) = consumer.commit_consumer_state(CommitMode::Sync) {
        warn!(%error, "final offset commit failed");
    }
    let _: TopicPartitionList = {
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&state.config.kafka.input_topic, 0, Offset::Invalid)
            .ok();
        list
    };

    info!("kafka consumer stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use crate::tools::kafka::testing::RecordingPublisher;

    #[test]
    fn structured_payloads_are_parsed() {
        let task = parse_payload(r#"{"prompt":"sync users","correlation_id":"c-1"}"#);
        assert_eq!(task.prompt, "sync users");
        assert_eq!(task.correlation_id.as_deref(), Some("c-1"));
        assert_eq!(task.worker, None, "routing is optional");
    }

    #[test]
    fn a_payload_may_name_the_worker_it_wants() {
        // Producers that know which specialist they need should be able to say
        // so without a second topic per worker.
        let task = parse_payload(r#"{"prompt":"review this","worker":"role:reviewer"}"#);
        assert_eq!(task.worker.as_deref(), Some("role:reviewer"));
    }

    #[test]
    fn plain_text_payloads_are_treated_as_the_prompt() {
        // Lets the agent be dropped onto an existing plain-text topic.
        let task = parse_payload("just do the thing");
        assert_eq!(task.prompt, "just do the thing");
        assert_eq!(task.correlation_id, None);
    }

    #[test]
    fn json_without_a_prompt_field_falls_back_to_raw_text() {
        // An unrelated JSON event is still a usable task description.
        let task = parse_payload(r#"{"event":"order.created","id":9}"#);
        assert!(task.prompt.contains("order.created"));
    }

    #[tokio::test]
    async fn a_task_is_executed_and_its_result_published() {
        let publisher = Arc::new(RecordingPublisher::default());
        let (state, _workers) = AppState::started_with_publisher(
            Arc::new(ScriptedBrain::always_text("m", "synced 12 users")),
            publisher.clone(),
        );

        let outcome =
            handle_payload(&state, r#"{"prompt":"sync","correlation_id":"c-9"}"#, None).await;

        assert!(outcome.ok);
        assert_eq!(outcome.output, "synced 12 users");

        let sent = publisher.sent.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "agent.output", "must go to the output topic");
        assert_eq!(sent[0].1.as_deref(), Some("c-9"), "keyed by correlation id");
        let body: serde_json::Value = serde_json::from_str(&sent[0].2).unwrap();
        assert_eq!(body["output"], "synced 12 users");
    }

    #[tokio::test]
    async fn the_message_key_becomes_the_correlation_id_when_the_body_has_none() {
        let publisher = Arc::new(RecordingPublisher::default());
        let (state, _workers) = AppState::started_with_publisher(
            Arc::new(ScriptedBrain::always_text("m", "ok")),
            publisher.clone(),
        );

        let outcome = handle_payload(&state, "do work", Some("order-77")).await;
        assert_eq!(outcome.correlation_id.as_deref(), Some("order-77"));
    }

    #[tokio::test]
    async fn failures_are_published_too_so_consumers_never_hang() {
        let publisher = Arc::new(RecordingPublisher::default());
        let (state, _workers) = AppState::started_with_publisher(
            Arc::new(ScriptedBrain::always_failing("m", "provider down")),
            publisher.clone(),
        );

        let outcome = handle_payload(&state, "do work", None).await;

        assert!(!outcome.ok);
        let sent = publisher.sent.lock().unwrap();
        assert_eq!(sent.len(), 1, "a failed run must still emit a result");
        let body: serde_json::Value = serde_json::from_str(&sent[0].2).unwrap();
        assert_eq!(body["ok"], false);
        assert!(body["error"].as_str().unwrap().contains("provider down"));
    }

    #[tokio::test]
    async fn empty_payloads_never_reach_the_provider() {
        let brain = Arc::new(ScriptedBrain::always_text("m", "ok"));
        let (state, _workers) = AppState::started(brain.clone());

        let outcome = handle_payload(&state, "   ", None).await;

        assert!(!outcome.ok);
        assert_eq!(brain.call_count(), 0);
    }

    #[tokio::test]
    async fn runs_are_counted_towards_health() {
        let (state, _workers) = AppState::started(Arc::new(ScriptedBrain::always_text("m", "ok")));
        handle_payload(&state, "one", None).await;
        handle_payload(&state, "two", None).await;
        assert_eq!(state.health.snapshot_runs(), (2, 0));
    }

    #[tokio::test]
    async fn a_missing_publisher_does_not_break_processing() {
        // Kafka-as-a-tool may be disabled while the REST trigger is running.
        let (state, _workers) =
            AppState::started(Arc::new(ScriptedBrain::always_text("m", "fine")));
        let outcome = handle_payload(&state, "go", None).await;
        assert!(outcome.ok);
    }
}
