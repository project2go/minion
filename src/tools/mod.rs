//! Built-in tools exposed to the model.
//!
//! Every tool is a typed implementation of rig's `PortableTool` contract, and
//! every tool that reaches outside the process carries its own policy guard
//! (host allowlist, read-only SQL, filesystem sandbox, topic allowlist). Those
//! guards are enforced in Rust and cannot be overridden by the prompt.

pub mod file;
pub mod http;
/// The Kafka connector: the `kafka_publish` tool and the librdkafka producer.
///
/// **F19.** Gated because §2.9 of `docs/optimization-plan.md` traced the job
/// flow and found Kafka nowhere inside it: the internal queue is a
/// `tokio::sync::mpsc`, the concurrency bound is an in-process `Semaphore`, and
/// Kafka is five `Option`-guarded call sites at the process boundary. An
/// optional capability should be optional in the dependency graph too --
/// otherwise the CLI one-shot, the REST-only service and the cron worker all
/// compile and ship the whole librdkafka C library for a trigger they never
/// start.
///
/// The *seam* -- [`publisher::EventPublisher`] -- is deliberately not gated, so
/// a build without this feature still has somewhere to send a run envelope.
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod mcp;
pub mod policy;
pub mod publisher;
pub mod registry;
pub mod sql;
