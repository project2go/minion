//! Minion -- a headless, agentic tool-calling runtime.
//!
//! The crate is deliberately split so that the *decision* layer (the ReAct
//! loop) never depends on the *transport* layer (Kafka/HTTP/cron). The loop
//! talks to a [`llm::engine::Brain`] and a [`tools::registry::ToolRegistry`],
//! both of which are traits -- which is what makes the whole agent unit
//! testable with no provider, no broker, and no database.

pub mod config;
pub mod error;
pub mod llm;
pub mod monitor;
pub mod runtime;
pub mod tools;
pub mod triggers;

pub use config::Config;
pub use error::{MinionError, Result};
