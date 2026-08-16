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
//!
//! Messages are processed **concurrently**, bounded by `max_concurrent_runs`
//! (F2), which means they finish out of order -- so the commit is of the
//! contiguous prefix rather than of whatever finished last. That bookkeeping
//! lives in [`crate::triggers::offsets`], where it is unit-testable with no
//! broker; it is the part of this change that carries the risk.

use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde::Deserialize;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::error::{MinionError, Result};
use crate::llm::r#loop::RunOutcome;
use crate::runtime::AppState;
use crate::triggers::offsets::OffsetTracker;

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
    let topic = &state.config.kafka.output_topic;
    let body = serde_json::to_string(&outcome)
        .unwrap_or_else(|e| format!(r#"{{"ok":false,"error":"encode failed: {e}"}}"#));

    if let Err(error) = state
        .publisher
        .publish(topic, outcome.correlation_id.as_deref(), &body)
        .await
    {
        error!(%error, topic, "failed to publish agent result");
    }

    outcome
}

/// librdkafka properties that bound the consumer's fetch queue.
///
/// **This is the single largest memory finding in the codebase (F1).**
/// librdkafka pre-buffers `queued.max.messages.kbytes = 65536` (64 MB) and
/// `queued.min.messages = 100000` **per partition** by default. On a
/// backlogged topic the consumer fills that within seconds of subscribing and
/// then holds it: measured **87.7 MB RSS**, against 11.0 MB with these values.
///
/// The mismatch is structural rather than accidental. Minion drains at LLM
/// speed -- hundreds of milliseconds per message, because each one is an agent
/// run -- while librdkafka fetches at broker speed. A 64 MB queue in front of a
/// consumer that retires a handful of messages a second is not throughput; it
/// is just resident memory, and it is memory `RunLimits` cannot see because it
/// lives in the C library.
///
/// These are defaults, not a policy: [`consumer_config`] applies them *before*
/// `kafka.extra`, so an operator with a genuinely fast-draining consumer can
/// raise any of them back.
pub const DENSITY_DEFAULTS: &[(&str, &str)] = &[
    ("queued.max.messages.kbytes", "2048"),
    ("queued.min.messages", "200"),
    ("fetch.message.max.bytes", "262144"),
    ("fetch.max.bytes", "2097152"),
    ("receive.message.max.bytes", "4194304"),
    // Statistics callbacks allocate a JSON document per interval for a
    // consumer nobody is polling stats from.
    ("statistics.interval.ms", "0"),
];

/// Assemble the consumer's client configuration.
///
/// Split out from [`build_consumer`] so the property precedence -- ours first,
/// the operator's last -- is testable without a broker. That ordering is the
/// whole contract: a density default that an operator cannot override is a
/// second bug wearing the first one's clothes.
pub fn consumer_config(config: &crate::config::KafkaConfig) -> ClientConfig {
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &config.brokers)
        .set("group.id", &config.group_id)
        // Manual commits: see the at-least-once note at the top of the module.
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "45000");

    for (key, value) in DENSITY_DEFAULTS {
        client.set(*key, *value);
    }

    // Operator overrides land last, deliberately.
    for (key, value) in &config.extra {
        client.set(key, value);
    }

    client
}

/// Build the consumer.
fn build_consumer(state: &AppState) -> Result<StreamConsumer> {
    let config = &state.config.kafka;
    let client = consumer_config(config);

    let consumer: StreamConsumer = client
        .create()
        .map_err(|e| MinionError::Kafka(format!("consumer init failed: {e}")))?;

    consumer
        .subscribe(&[config.input_topic.as_str()])
        .map_err(|e| MinionError::Kafka(format!("subscribe failed: {e}")))?;

    Ok(consumer)
}

/// Commit the contiguous prefix for one partition.
///
/// Kafka's committed offset is "the next offset to read", so a *processed*
/// offset of 4 commits 5. Getting that off by one either replays the last
/// message of every restart or silently skips it.
fn commit_prefix(
    consumer: &StreamConsumer,
    topic: &str,
    partition: i32,
    processed: i64,
    mode: CommitMode,
) -> Result<()> {
    let mut list = TopicPartitionList::new();
    list.add_partition_offset(topic, partition, Offset::Offset(processed + 1))
        .map_err(|e| MinionError::Kafka(format!("offset list: {e}")))?;
    consumer
        .commit(&list, mode)
        .map_err(|e| MinionError::Kafka(format!("commit failed: {e}")))
}

/// Consume until shutdown, draining in-flight work first.
///
/// # F2: why this spawns
///
/// This loop used to `await` the entire agent run inline before returning to
/// `recv()`, so it held a concurrency of exactly one regardless of how many
/// worker replicas were configured beneath it. Measured on the same binary,
/// the same config (8 replicas, cap 8) and the same 9-turn workload:
///
/// ```text
/// POST /execute (REST)   12.35 runs/s
/// Kafka consumer          2.00 runs/s    <- the serial rate
/// ```
///
/// The REST trigger hands each request to `WorkerPool::route`, which picks the
/// least-loaded replica, so it scales as designed. The Kafka trigger never
/// offered a second message, so no amount of concurrency underneath could help
/// -- and Kafka is the path a cluster deployment actually uses.
///
/// Two things bound what the spawn lets loose:
///
/// * **A permit is taken before the message is pulled**, not after. Pulling
///   first and then blocking on capacity would buffer messages in the process
///   that librdkafka was already buffering for us -- the F1 problem, one layer
///   up. `max_concurrent_runs` therefore still bounds peak memory, which is the
///   whole reason that knob exists.
/// * **Offsets commit only their contiguous prefix** ([`OffsetTracker`]).
///   Committing in completion order would lose a slow message that finished
///   after a fast one behind it.
pub async fn run(state: AppState, shutdown: CancellationToken) -> Result<()> {
    let consumer = Arc::new(build_consumer(&state)?);
    let concurrency = state.config.runtime.max_concurrent_runs.max(1);
    let permits = Arc::new(Semaphore::new(concurrency));
    let tracker = Arc::new(StdMutex::new(OffsetTracker::new()));

    info!(
        topic = %state.config.kafka.input_topic,
        group = %state.config.kafka.group_id,
        concurrency,
        "kafka consumer started"
    );

    loop {
        // Backpressure first. Acquiring before `recv` is what keeps the
        // in-process backlog bounded by configuration rather than by broker
        // throughput.
        let permit = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            permit = Arc::clone(&permits).acquire_owned() => match permit {
                Ok(permit) => permit,
                // Only possible if the semaphore was closed, which nothing does.
                Err(_) => break,
            },
        };

        let message = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            message = consumer.recv() => message,
        };

        let message = match message {
            Ok(message) => message,
            Err(error) => {
                // Transport hiccups are normal; librdkafka reconnects.
                warn!(%error, "kafka receive error");
                continue;
            }
        };

        let topic = message.topic().to_string();
        let partition = message.partition();
        let offset = message.offset();

        // A skipped message is a *completed* one as far as offsets go, so it
        // goes through the tracker like any other. Committing its offset
        // directly would acknowledge past any earlier message still in flight
        // -- the exact loss the tracker exists to prevent, arriving through the
        // one path that looks too trivial to need it.
        let skip = |reason: &str| {
            warn!(partition, offset, "skipping payload: {reason}");
            if let Ok(mut guard) = tracker.lock() {
                guard.started(&topic, partition, offset);
                if let Some(processed) = guard.finished(&topic, partition, offset) {
                    let _ =
                        commit_prefix(&consumer, &topic, partition, processed, CommitMode::Async);
                }
            }
        };

        let payload = match message.payload_view::<str>() {
            Some(Ok(payload)) => payload.to_string(),
            Some(Err(error)) => {
                skip(&format!("not utf-8: {error}"));
                continue;
            }
            None => {
                skip("empty");
                continue;
            }
        };

        let key = message
            .key()
            .and_then(|k| std::str::from_utf8(k).ok())
            .map(str::to_string);

        // The message is released here: everything the run needs has been
        // copied out, so librdkafka can reclaim its buffer rather than holding
        // it for the duration of an LLM conversation.
        drop(message);

        if let Ok(mut tracker) = tracker.lock() {
            tracker.started(&topic, partition, offset);
        }

        let state = state.clone();
        let consumer = Arc::clone(&consumer);
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move {
            let outcome = handle_payload(&state, &payload, key.as_deref()).await;
            info!(
                ok = outcome.ok,
                turns = outcome.turns,
                partition,
                offset,
                correlation_id = ?outcome.correlation_id,
                "processed kafka task"
            );

            // Commit regardless of agent success: the result (including the
            // failure envelope) has already been published, so replaying would
            // duplicate work without adding information.
            let committable = tracker
                .lock()
                .ok()
                .and_then(|mut tracker| tracker.finished(&topic, partition, offset));

            if let Some(processed) = committable
                && let Err(error) =
                    commit_prefix(&consumer, &topic, partition, processed, CommitMode::Async)
            {
                warn!(%error, partition, processed, "failed to commit offset");
            }

            // Released last, so a permit is never free while its offset is
            // still un-committed.
            drop(permit);
        });
    }

    // Drain: every permit back in hand means every spawned run has finished and
    // recorded its offset. Bounded, because a run has its own deadline.
    info!("kafka consumer draining");
    let outstanding = tracker.lock().map(|t| t.in_flight()).unwrap_or(0);
    if outstanding > 0 {
        info!(outstanding, "waiting for in-flight runs");
    }
    let _drained = permits.acquire_many(concurrency as u32).await;

    // Best-effort synchronous commit of the contiguous prefix on every
    // partition we made progress on.
    let final_offsets = tracker
        .lock()
        .map(|tracker| tracker.all_committable())
        .unwrap_or_default();
    for (topic, partition, processed) in final_offsets {
        if let Err(error) = commit_prefix(
            &consumer,
            &topic,
            partition,
            processed,
            CommitMode::Sync,
        ) {
            warn!(%error, topic, partition, "final offset commit failed");
        }
    }

    info!("kafka consumer stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use crate::tools::kafka::testing::RecordingPublisher;

    // --- F1: the fetch queue is bounded by default --------------------------

    #[test]
    fn the_consumer_bounds_its_fetch_queue_by_default() {
        // The test that would have caught F1. librdkafka's own defaults are
        // 64 MB and 100,000 messages *per partition*; a consumer that retires
        // one message per LLM call has no use for either.
        let config = crate::config::KafkaConfig::default();
        let client = consumer_config(&config);

        assert_eq!(
            client.get("queued.max.messages.kbytes"),
            Some("2048"),
            "librdkafka defaults to 65536 (64 MB per partition), which measured \
             87.7 MB of RSS on a backlogged topic"
        );
        assert_eq!(client.get("queued.min.messages"), Some("200"));
        assert_eq!(client.get("statistics.interval.ms"), Some("0"));
    }

    #[test]
    fn operator_extra_overrides_density_defaults() {
        // Density defaults must be defaults. A deployment that genuinely
        // drains fast has to be able to buy the buffer back, and `extra` is
        // the documented way to say so.
        let mut config = crate::config::KafkaConfig::default();
        config
            .extra
            .insert("queued.min.messages".into(), "50000".into());
        config
            .extra
            .insert("session.timeout.ms".into(), "10000".into());

        let client = consumer_config(&config);

        assert_eq!(
            client.get("queued.min.messages"),
            Some("50000"),
            "the operator's value must survive; ours is applied first for exactly this reason"
        );
        assert_eq!(
            client.get("session.timeout.ms"),
            Some("10000"),
            "`extra` outranks the base settings too, not just the density block"
        );
        assert_eq!(
            client.get("queued.max.messages.kbytes"),
            Some("2048"),
            "overriding one property must not discard the rest"
        );
    }

    #[test]
    fn the_group_and_topic_reach_the_client() {
        let config = crate::config::KafkaConfig {
            brokers: "broker-1:9092,broker-2:9092".into(),
            group_id: "squad-7".into(),
            ..Default::default()
        };

        let client = consumer_config(&config);
        assert_eq!(
            client.get("bootstrap.servers"),
            Some("broker-1:9092,broker-2:9092")
        );
        assert_eq!(client.get("group.id"), Some("squad-7"));
        assert_eq!(
            client.get("enable.auto.commit"),
            Some("false"),
            "manual commits are what make the pipeline at-least-once"
        );
    }

    #[test]
    fn a_secured_broker_can_be_configured_through_extra() {
        // F18. Every managed Kafka -- MSK, Confluent Cloud, Redpanda Cloud,
        // Aiven -- requires SASL_SSL, so "point minion at an external bus"
        // (F17) is only true if these properties survive into the client.
        //
        // Whether librdkafka *honours* them is a build-time question, answered
        // by the `ssl-vendored`/`sasl` features; this asserts the plumbing.
        let mut config = crate::config::KafkaConfig::default();
        for (key, value) in [
            ("security.protocol", "SASL_SSL"),
            ("sasl.mechanisms", "SCRAM-SHA-512"),
            ("sasl.username", "minion"),
            ("sasl.password", "hunter2"),
        ] {
            config.extra.insert(key.into(), value.into());
        }

        let client = consumer_config(&config);
        assert_eq!(client.get("security.protocol"), Some("SASL_SSL"));
        assert_eq!(
            client.get("sasl.mechanisms"),
            Some("SCRAM-SHA-512")
        );
    }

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
