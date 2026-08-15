//! Minion -- a headless, agentic tool-calling runtime.
//!
//! The crate is deliberately split so that the *decision* layer (the ReAct
//! loop) never depends on the *transport* layer (Kafka/HTTP/cron). The loop
//! talks to a [`llm::engine::Brain`] and a [`tools::registry::ToolRegistry`],
//! both of which are traits -- which is what makes the whole agent unit
//! testable with no provider, no broker, and no database.

pub mod config;
pub mod control;
pub mod error;
pub mod id;
pub mod llm;
pub mod monitor;
pub mod runtime;
pub mod team;
pub mod tools;
pub mod triggers;
pub mod worker;

pub use config::Config;
pub use error::{MinionError, Result};
pub use id::InstanceId;
