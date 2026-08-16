//! Where a finished run goes.
//!
//! Every agent run produces an envelope -- what was asked, what came back, how
//! many turns it took. Three paths emit one: the Kafka trigger, the cron
//! trigger, and the heartbeat. Historically all three assumed a broker, and the
//! development stack supplied one, so nobody noticed that two of them had no
//! other sink.
//!
//! [F21](../../../docs/optimization-plan.md) is what that costs once Kafka
//! becomes opt-in ([F19]): a cron-triggered agent on a default build produces
//! work that goes nowhere machine-readable. The run happened, the envelope was
//! built, and the only record is a log line. That is a functional gap, not a
//! footprint one -- and shipping the feature gate without fixing it would trade
//! a memory problem for a correctness problem, which is a bad trade at any size.
//!
//! So the trait lives here, outside the Kafka module and outside the `kafka`
//! feature, with an implementation that always exists.

use std::time::Duration;

use async_trait::async_trait;
use thiserror::Error;
use tracing::info;

/// Why an envelope could not be published.
///
/// Shared by every sink: the topic-policy variants are about the *destination*,
/// not about Kafka, and a webhook sink will want the same allowlist semantics.
#[derive(Debug, Error)]
pub enum PublishError {
    #[error("topic must not be empty")]
    EmptyTopic,
    #[error("topic `{topic}` is not in the allowlist")]
    TopicNotAllowed { topic: String },
    #[error("publish failed: {0}")]
    Publish(String),
}

/// Anything that can put bytes on a named destination.
///
/// This trait is the seam that makes Kafka optional in the build as well as in
/// the control flow. `AppState::publisher` is an `Option<Arc<dyn EventPublisher>>`
/// and every call site is already `if let Some(..)`, so adding sinks needs no
/// change to the run path.
#[async_trait]
pub trait EventPublisher: Send + Sync {
    async fn publish(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &str,
    ) -> Result<(), PublishError>;

    /// Block until buffered messages are delivered.
    ///
    /// Defaults to a no-op so in-memory and line-oriented publishers need not
    /// implement it; the librdkafka producer overrides it, which is what makes
    /// graceful shutdown actually durable.
    fn flush(&self, _timeout: Duration) -> Result<(), PublishError> {
        Ok(())
    }

    /// Human-readable name, for the startup log and `/readyz`.
    fn describe(&self) -> &'static str {
        "publisher"
    }
}

/// One JSON line per envelope, on stdout.
///
/// The correct default for a container: the orchestrator's log pipeline is
/// already collecting stdout, so a cron-only deployment with no broker is
/// observable from the data plane with no additional infrastructure at all.
///
/// Deliberately **one line, not pretty-printed**. That is not pedantry -- a
/// multi-line JSON document interleaved with concurrent workers' output is not
/// parseable by any log shipper, and the same distinction is why F3 exists.
pub struct StdoutPublisher;

#[async_trait]
impl EventPublisher for StdoutPublisher {
    async fn publish(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &str,
    ) -> Result<(), PublishError> {
        if topic.trim().is_empty() {
            return Err(PublishError::EmptyTopic);
        }
        // Through `tracing` rather than `println!` so it inherits the process's
        // JSON-vs-text formatting, its filter, and its writer -- and so it does
        // not interleave badly with everything else the process emits.
        info!(
            target: "minion::event",
            topic,
            key = key.unwrap_or_default(),
            // The envelope is already JSON; embedding it as a field keeps the
            // line one object rather than two concatenated ones.
            envelope = payload,
            "agent event"
        );
        Ok(())
    }

    fn describe(&self) -> &'static str {
        "stdout"
    }
}

/// A sink that accepts everything and keeps nothing.
///
/// For deployments that genuinely want the envelope discarded -- a CLI-driven
/// agent, a test rig -- so that "no sink" is a stated choice rather than the
/// accident F21 describes.
pub struct NullPublisher;

#[async_trait]
impl EventPublisher for NullPublisher {
    async fn publish(
        &self,
        _topic: &str,
        _key: Option<&str>,
        _payload: &str,
    ) -> Result<(), PublishError> {
        Ok(())
    }

    fn describe(&self) -> &'static str {
        "none"
    }
}

// ---------------------------------------------------------------------------
// Test doubles
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use super::*;

    /// Records what would have been published.
    #[derive(Default)]
    pub struct RecordingPublisher {
        pub sent: std::sync::Mutex<Vec<(String, Option<String>, String)>>,
        pub fail: bool,
    }

    impl RecordingPublisher {
        pub fn failing() -> Self {
            Self {
                fail: true,
                ..Default::default()
            }
        }
    }

    #[async_trait]
    impl EventPublisher for RecordingPublisher {
        async fn publish(
            &self,
            topic: &str,
            key: Option<&str>,
            payload: &str,
        ) -> Result<(), PublishError> {
            if self.fail {
                return Err(PublishError::Publish("broker unreachable".into()));
            }
            self.sent.lock().unwrap().push((
                topic.to_string(),
                key.map(str::to_string),
                payload.to_string(),
            ));
            Ok(())
        }

        fn describe(&self) -> &'static str {
            "recording"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_stdout_sink_accepts_an_envelope() {
        let sink = StdoutPublisher;
        sink.publish("agent.output", Some("c-1"), r#"{"ok":true}"#)
            .await
            .expect("stdout is always available");
        assert_eq!(sink.describe(), "stdout");
    }

    #[tokio::test]
    async fn the_stdout_sink_still_refuses_an_empty_topic() {
        // The topic is the routing key a log-based consumer filters on, so an
        // empty one is as wrong here as it is on a broker.
        let error = StdoutPublisher
            .publish("  ", None, "{}")
            .await
            .expect_err("must be refused");
        assert!(matches!(error, PublishError::EmptyTopic));
    }

    #[tokio::test]
    async fn the_null_sink_discards_without_failing() {
        NullPublisher
            .publish("agent.output", None, "{}")
            .await
            .expect("discarding is not an error");
        assert_eq!(NullPublisher.describe(), "none");
    }
}
