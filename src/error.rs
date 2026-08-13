//! Crate-wide error type.
//!
//! Every fallible boundary in the runtime funnels through [`MinionError`] so
//! that triggers (CLI, Kafka, REST, Cron) can render failures uniformly without
//! caring which subsystem produced them.

use thiserror::Error;

/// Result alias used throughout the runtime.
pub type Result<T, E = MinionError> = std::result::Result<T, E>;

/// The single error type crossing module boundaries.
#[derive(Debug, Error)]
pub enum MinionError {
    /// Configuration was missing, malformed, or failed a validation invariant.
    #[error("configuration error: {0}")]
    Config(String),

    /// The LLM provider rejected the request or returned an unusable response.
    #[error("llm error: {0}")]
    Llm(String),

    /// The ReAct loop hit `MAX_TURNS` without the model producing a final answer.
    ///
    /// Carried separately from [`MinionError::Llm`] because callers frequently
    /// want to treat budget exhaustion as a retryable/soft failure.
    #[error("agent exceeded max turns ({max_turns}) without a final answer")]
    MaxTurnsExceeded { max_turns: usize },

    /// A tool was requested by name but is not present in the registry.
    #[error("unknown tool: {0}")]
    UnknownTool(String),

    /// A tool ran but failed. The loop feeds this back to the model rather than
    /// aborting, so the string is model-visible.
    #[error("tool `{tool}` failed: {source_message}")]
    ToolFailed {
        tool: String,
        source_message: String,
    },

    /// A tool call was rejected before execution by a safety guard
    /// (read-only SQL enforcement, filesystem sandbox, host allowlist).
    #[error("tool `{tool}` rejected: {reason}")]
    ToolRejected { tool: String, reason: String },

    /// Kafka producer/consumer failure.
    #[error("kafka error: {0}")]
    Kafka(String),

    /// Database connection or query failure.
    #[error("database error: {0}")]
    Database(String),

    /// MCP transport/protocol failure.
    #[error("mcp error: {0}")]
    Mcp(String),

    /// Outbound HTTP failure from the `http_request` tool.
    #[error("http error: {0}")]
    Http(String),

    /// Local filesystem failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON encode/decode failure.
    #[error("serde error: {0}")]
    Serde(#[from] serde_json::Error),
}

impl MinionError {
    /// Render the error as text safe to hand back to the model as a tool result.
    ///
    /// The ReAct loop treats tool failure as *information*, not termination: the
    /// model gets to see what went wrong and try a different approach.
    pub fn as_tool_feedback(&self) -> String {
        format!("ERROR: {self}")
    }
}
