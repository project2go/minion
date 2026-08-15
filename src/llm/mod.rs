//! The brain: provider wiring and the ReAct loop.

pub mod engine;
// `loop` is a Rust keyword, so the module is declared with a raw identifier.
// This keeps the file named `loop.rs` as specified while remaining legal Rust.
#[path = "loop.rs"]
pub mod r#loop;
pub mod models;
pub mod resilient;

pub use engine::{Brain, BrainRequest};
pub use r#loop::{AgentRun, ReactLoop, RunOutcome};
pub use resilient::{CircuitBreaker, ResilientBrain};
