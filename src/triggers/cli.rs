//! CLI trigger: one-shot execution.
//!
//! `minion run --prompt "..."` runs a single task and exits with a status code
//! that reflects the outcome, so it composes with shell scripts, CI steps, and
//! Kubernetes `Job` resources.

use crate::llm::r#loop::RunOutcome;
use crate::runtime::AppState;

/// Run one prompt and return the outcome.
pub async fn run_once(
    state: &AppState,
    prompt: String,
    correlation_id: Option<String>,
) -> RunOutcome {
    let outcome = RunOutcome::from_result(state.agent.run(prompt).await, correlation_id);
    state.health.record_run(outcome.ok);
    outcome
}

/// Render an outcome for a terminal or a log pipeline.
///
/// `json` emits the full envelope (transcript included) for machine consumers;
/// otherwise just the model's answer goes to stdout, which is what a shell
/// pipeline actually wants.
pub fn render(outcome: &RunOutcome, json: bool) -> String {
    if json {
        serde_json::to_string_pretty(outcome).unwrap_or_else(|e| format!(r#"{{"error":"{e}"}}"#))
    } else if outcome.ok {
        outcome.output.clone()
    } else {
        format!(
            "error: {}",
            outcome.error.as_deref().unwrap_or("unknown failure")
        )
    }
}

/// Process exit code: 0 on success, 1 on failure.
pub fn exit_code(outcome: &RunOutcome) -> i32 {
    if outcome.ok { 0 } else { 1 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use std::sync::Arc;

    #[tokio::test]
    async fn a_successful_run_prints_only_the_answer() {
        let state =
            AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "42 users synced")));
        let outcome = run_once(&state, "sync".into(), None).await;

        assert_eq!(render(&outcome, false), "42 users synced");
        assert_eq!(exit_code(&outcome), 0);
    }

    #[tokio::test]
    async fn a_failed_run_exits_nonzero_so_ci_notices() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_failing("m", "no api key")));
        let outcome = run_once(&state, "sync".into(), None).await;

        assert_eq!(exit_code(&outcome), 1);
        assert!(render(&outcome, false).contains("no api key"));
    }

    #[tokio::test]
    async fn json_mode_emits_the_full_transcript() {
        let state = AppState::for_test(Arc::new(ScriptedBrain::always_text("m", "ok")));
        let outcome = run_once(&state, "go".into(), Some("cli-1".into())).await;

        let rendered = render(&outcome, true);
        let parsed: serde_json::Value = serde_json::from_str(&rendered).expect("valid JSON");
        assert_eq!(parsed["ok"], true);
        assert_eq!(parsed["correlation_id"], "cli-1");
        assert!(parsed["tool_calls"].is_array());
    }
}
