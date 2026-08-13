//! Entrypoints that start an agent run.
//!
//! Each trigger is only an adapter: it turns some external event (a command,
//! a Kafka record, an HTTP request, a clock tick) into a prompt, hands it to
//! the shared `ReactLoop`, and reports the result in whatever shape its
//! transport expects. None of them contain agent logic.

pub mod cli;
pub mod cron;
pub mod kafka;
pub mod rest;
