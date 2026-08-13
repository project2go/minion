//! Health, heartbeat, and shutdown.
pub mod health;

pub use health::{HealthState, heartbeat, shutdown_signal};
