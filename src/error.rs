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

    /// An operation exceeded its deadline.
    ///
    /// Separate from [`MinionError::Llm`] because a timeout is the one failure
    /// that is *always* the runtime's fault to handle: nothing downstream will
    /// ever answer, so the caller must move on rather than keep waiting.
    #[error("{operation} timed out after {seconds}s")]
    Timeout { operation: String, seconds: u64 },

    /// Work was cancelled by an operator command or by shutdown.
    #[error("run cancelled: {0}")]
    Cancelled(String),

    /// The provider circuit breaker is open, so the call was refused without
    /// being attempted.
    #[error(
        "circuit breaker open for {model}: {consecutive_failures} consecutive failures; retry in {retry_in_secs}s"
    )]
    CircuitOpen {
        model: String,
        consecutive_failures: u32,
        retry_in_secs: u64,
    },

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
    /// Whether retrying the same call could plausibly succeed.
    ///
    /// The distinction that matters operationally: a 401 will fail identically
    /// forever and retrying it just multiplies the latency of a broken deploy,
    /// while a 503, a rate limit, or a dropped socket is very likely to work on
    /// the next attempt. Classification is textual because providers report
    /// these over a dozen different response shapes and `rig` flattens them all
    /// to a message.
    pub fn is_transient(&self) -> bool {
        match self {
            // Nothing will ever answer, but the *next* attempt might.
            Self::Timeout { .. } => true,
            // Refusing to call an endpoint we already know is down is the
            // breaker working as intended -- waiting it out is not a retry.
            Self::CircuitOpen { .. } => false,
            Self::Cancelled(_) => false,
            Self::Llm(message) | Self::Http(message) => {
                let message = message.to_ascii_lowercase();
                const TRANSIENT: &[&str] = &[
                    "429",
                    "500",
                    "502",
                    "503",
                    "504",
                    "rate limit",
                    "rate_limit",
                    "overloaded",
                    "timeout",
                    "timed out",
                    "connection",
                    "connect error",
                    "broken pipe",
                    "reset by peer",
                    "temporarily",
                    "try again",
                    "unavailable",
                    "eof",
                ];
                const PERMANENT: &[&str] = &[
                    "401",
                    "403",
                    "404",
                    "invalid api key",
                    "unauthorized",
                    "does not exist",
                    "not found",
                ];
                // A permanent marker wins: "404 service unavailable" is a bad
                // URL, not an outage.
                if PERMANENT.iter().any(|marker| message.contains(marker)) {
                    return false;
                }
                TRANSIENT.iter().any(|marker| message.contains(marker))
            }
            _ => false,
        }
    }

    /// Render the error as text safe to hand back to the model as a tool result.
    ///
    /// The ReAct loop treats tool failure as *information*, not termination: the
    /// model gets to see what went wrong and try a different approach.
    pub fn as_tool_feedback(&self) -> String {
        format!("ERROR: {self}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outages_and_rate_limits_are_worth_retrying() {
        for message in [
            "503 Service Unavailable",
            "429 Too Many Requests",
            "upstream connect error",
            "the server is overloaded, please try again",
            "connection reset by peer",
        ] {
            assert!(
                MinionError::Llm(message.into()).is_transient(),
                "should retry: {message}"
            );
        }
    }

    #[test]
    fn credential_and_routing_failures_are_not() {
        // Retrying a 401 only multiplies the latency of a broken deploy.
        for message in [
            "401 Unauthorized",
            "invalid api key provided",
            "404 model `gpt-9` does not exist",
        ] {
            assert!(
                !MinionError::Llm(message.into()).is_transient(),
                "should not retry: {message}"
            );
        }
    }

    #[test]
    fn a_permanent_marker_wins_over_a_transient_one() {
        // "404 service unavailable" is a bad URL, not an outage.
        let error = MinionError::Llm("404 service unavailable".into());
        assert!(!error.is_transient());
    }

    #[test]
    fn a_timeout_is_retryable_but_an_open_breaker_is_not() {
        assert!(
            MinionError::Timeout {
                operation: "completion".into(),
                seconds: 30
            }
            .is_transient()
        );
        // Hammering an endpoint the breaker already knows is down is the
        // failure mode the breaker exists to prevent.
        assert!(
            !MinionError::CircuitOpen {
                model: "m".into(),
                consecutive_failures: 5,
                retry_in_secs: 30
            }
            .is_transient()
        );
        assert!(!MinionError::Cancelled("operator stop".into()).is_transient());
    }

    #[test]
    fn config_errors_are_never_retried() {
        assert!(!MinionError::Config("bad".into()).is_transient());
        assert!(!MinionError::MaxTurnsExceeded { max_turns: 3 }.is_transient());
    }
}
