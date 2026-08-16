//! `kafka_publish` -- emit an event to a topic from inside the loop.
//!
//! The producer sits behind the [`EventPublisher`] trait, which lives in
//! [`crate::tools::publisher`] rather than here. That is not tidying: the trait
//! is the seam that lets this whole module be compiled out (F19) while a build
//! without a broker still has somewhere to send a run envelope (F21).
//!
//! Everything in this file is behind `--features kafka`, including the
//! model-facing tool. Leaving `KafkaTool` ungated would compile -- it takes an
//! `Arc<dyn EventPublisher>` -- and would register a `kafka_publish` tool backed
//! by the stdout sink on a binary with no Kafka in it. The agent would be told
//! it can publish to a topic and would silently write to a log instead.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rig_core::tool::PortableTool;
use serde::Deserialize;

use crate::config::KafkaConfig;
pub use crate::tools::publisher::EventPublisher;
pub use crate::tools::publisher::PublishError;

/// Historical name for [`PublishError`], kept so call sites and tests written
/// against the Kafka-only world still read naturally.
pub type KafkaToolError = PublishError;

#[derive(Debug, Deserialize)]
pub struct KafkaArgs {
    /// Destination topic.
    pub topic: String,
    /// Message payload. Objects are serialized as JSON; strings are sent as-is.
    pub payload: serde_json::Value,
    /// Optional partition key.
    #[serde(default)]
    pub key: Option<String>,
}

/// The real librdkafka-backed publisher.
pub struct RdKafkaPublisher {
    producer: FutureProducer,
    timeout: Duration,
}

impl RdKafkaPublisher {
    /// Build a producer from configuration.
    pub fn new(config: &KafkaConfig) -> Result<Self, KafkaToolError> {
        let mut client = ClientConfig::new();
        client
            .set("bootstrap.servers", &config.brokers)
            // Small linger buys batching without adding meaningful latency to
            // an agent that publishes a handful of messages per run.
            .set("linger.ms", "5")
            .set("compression.type", "lz4")
            .set("message.timeout.ms", "30000")
            .set("enable.idempotence", "true");

        for (key, value) in &config.extra {
            client.set(key, value);
        }

        let producer = client
            .create()
            .map_err(|e| KafkaToolError::Publish(format!("producer init failed: {e}")))?;

        Ok(Self {
            producer,
            timeout: Duration::from_secs(30),
        })
    }
}

#[async_trait]
impl EventPublisher for RdKafkaPublisher {
    async fn publish(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &str,
    ) -> Result<(), KafkaToolError> {
        let mut record = FutureRecord::to(topic).payload(payload);
        if let Some(key) = key {
            record = record.key(key);
        }

        self.producer
            .send(record, self.timeout)
            .await
            .map_err(|(e, _)| KafkaToolError::Publish(e.to_string()))?;
        Ok(())
    }

    /// Drain the producer queue during graceful shutdown so a terminating pod
    /// does not drop already-computed results.
    fn flush(&self, timeout: Duration) -> Result<(), KafkaToolError> {
        use rdkafka::producer::Producer;
        self.producer
            .flush(timeout)
            .map_err(|e| KafkaToolError::Publish(e.to_string()))
    }

    fn describe(&self) -> &'static str {
        "kafka"
    }
}

/// The model-facing publish tool.
pub struct KafkaTool {
    publisher: Arc<dyn EventPublisher>,
    /// Empty means any topic is permitted.
    allowed_topics: Vec<String>,
}

impl KafkaTool {
    pub fn new(publisher: Arc<dyn EventPublisher>, allowed_topics: Vec<String>) -> Self {
        Self {
            publisher,
            allowed_topics,
        }
    }

    /// Topic egress policy, testable without a broker.
    pub fn check_topic(&self, topic: &str) -> Result<(), KafkaToolError> {
        if topic.trim().is_empty() {
            return Err(KafkaToolError::EmptyTopic);
        }
        if !self.allowed_topics.is_empty() && !self.allowed_topics.iter().any(|t| t == topic) {
            return Err(KafkaToolError::TopicNotAllowed {
                topic: topic.to_string(),
            });
        }
        Ok(())
    }
}

impl PortableTool for KafkaTool {
    const NAME: &'static str = "kafka_publish";
    type Args = KafkaArgs;
    type Output = serde_json::Value;
    type Error = KafkaToolError;

    fn description(&self) -> String {
        let scope = if self.allowed_topics.is_empty() {
            "Any topic may be used.".to_string()
        } else {
            format!("Permitted topics: {}.", self.allowed_topics.join(", "))
        };
        format!("Publish an event to a Kafka topic. {scope}")
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "topic": {"type": "string", "description": "Destination Kafka topic."},
                "payload": {"description": "Message body: a JSON object, array, or string."},
                "key": {"type": "string", "description": "Optional partition key."}
            },
            "required": ["topic", "payload"]
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        self.check_topic(&args.topic)?;

        // A JSON string payload is sent as the bare string; anything else is
        // serialized. This keeps `{"payload": "hello"}` from arriving as
        // `"hello"` (with quotes) on the topic.
        let payload = match &args.payload {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };

        self.publisher
            .publish(&args.topic, args.key.as_deref(), &payload)
            .await?;

        Ok(serde_json::json!({
            "published": true,
            "topic": args.topic,
            "bytes": payload.len(),
        }))
    }
}

/// Re-exported so `crate::tools::kafka::testing::RecordingPublisher` keeps
/// working for the tests written before the seam moved.
#[cfg(any(test, feature = "testing"))]
pub use crate::tools::publisher::testing;

#[cfg(test)]
mod tests {
    use super::testing::RecordingPublisher;
    use super::*;

    #[tokio::test]
    async fn publishes_json_objects_as_json() {
        let publisher = Arc::new(RecordingPublisher::default());
        let tool = KafkaTool::new(publisher.clone(), vec![]);

        let out = tool
            .call(KafkaArgs {
                topic: "events".into(),
                payload: serde_json::json!({"id": 7, "kind": "sync"}),
                key: Some("k-7".into()),
            })
            .await
            .expect("publish succeeds");

        assert_eq!(out["published"], true);
        let sent = publisher.sent.lock().unwrap();
        assert_eq!(sent[0].0, "events");
        assert_eq!(sent[0].1, Some("k-7".to_string()));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&sent[0].2).unwrap()["id"],
            7
        );
    }

    #[tokio::test]
    async fn string_payloads_are_sent_unquoted() {
        // Otherwise a downstream plain-text consumer sees `"hello"`, not `hello`.
        let publisher = Arc::new(RecordingPublisher::default());
        let tool = KafkaTool::new(publisher.clone(), vec![]);

        tool.call(KafkaArgs {
            topic: "events".into(),
            payload: serde_json::json!("hello"),
            key: None,
        })
        .await
        .expect("publish succeeds");

        assert_eq!(publisher.sent.lock().unwrap()[0].2, "hello");
    }

    #[tokio::test]
    async fn topic_allowlist_is_enforced() {
        let publisher = Arc::new(RecordingPublisher::default());
        let tool = KafkaTool::new(publisher.clone(), vec!["allowed".into()]);

        let err = tool
            .call(KafkaArgs {
                topic: "forbidden".into(),
                payload: serde_json::json!({}),
                key: None,
            })
            .await
            .expect_err("must be refused");

        assert!(matches!(err, KafkaToolError::TopicNotAllowed { .. }));
        assert!(
            publisher.sent.lock().unwrap().is_empty(),
            "nothing may be sent when policy refuses"
        );
    }

    #[tokio::test]
    async fn empty_topic_is_refused() {
        let tool = KafkaTool::new(Arc::new(RecordingPublisher::default()), vec![]);
        let err = tool
            .call(KafkaArgs {
                topic: "  ".into(),
                payload: serde_json::json!({}),
                key: None,
            })
            .await
            .expect_err("must be refused");
        assert!(matches!(err, KafkaToolError::EmptyTopic));
    }

    #[tokio::test]
    async fn broker_failure_is_returned_not_swallowed() {
        let tool = KafkaTool::new(Arc::new(RecordingPublisher::failing()), vec![]);
        let err = tool
            .call(KafkaArgs {
                topic: "events".into(),
                payload: serde_json::json!({}),
                key: None,
            })
            .await
            .expect_err("must surface");
        assert!(err.to_string().contains("broker unreachable"));
    }
}
