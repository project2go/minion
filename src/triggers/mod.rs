//! Entrypoints that start an agent run.
//!
//! Each trigger is only an adapter: it turns some external event (a command,
//! a Kafka record, an HTTP request, a clock tick) into a prompt, hands it to
//! the shared `ReactLoop`, and reports the result in whatever shape its
//! transport expects. None of them contain agent logic.

pub mod cli;
pub mod cron;
/// Contiguous-prefix offset tracking for the concurrent Kafka consumer.
///
/// Ungated even though only the Kafka trigger uses it: it is pure bookkeeping
/// over integers, it carries the risk of F2, and its tests must run on every
/// build rather than only on one built with `--features kafka`.
pub mod offsets;
/// The Kafka consumer trigger. See [`crate::tools::kafka`] for why it is gated.
#[cfg(feature = "kafka")]
pub mod kafka;
pub mod rest;
