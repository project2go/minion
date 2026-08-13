//! The ReAct (Reason + Act) loop.
//!
//! This is the whole agent, and it is deliberately small:
//!
//! ```text
//!   history := [user prompt]
//!   repeat up to MAX_TURNS:
//!       content := brain.complete(preamble, history, tool schemas)
//!       if content has no tool calls -> return its text        (terminal)
//!       append the assistant turn to history
//!       run every requested tool concurrently
//!       append each result as a tool_result message
//!   -> MaxTurnsExceeded
//! ```
//!
//! Two design decisions are load-bearing:
//!
//! * **Tool failure is not run failure.** A tool that errors returns its error
//!   text to the model as an ordinary tool result. Models routinely recover by
//!   fixing arguments or choosing another approach; aborting the run would
//!   throw that away.
//! * **The turn budget is enforced by the runtime, never by the prompt.** A
//!   model cannot talk its way past `max_turns`.

use std::sync::Arc;
use std::time::Instant;

use rig_core::OneOrMany;
use rig_core::completion::{AssistantContent, Message, ToolDefinition};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::error::{MinionError, Result};
use crate::llm::engine::{Brain, BrainRequest};
use crate::tools::registry::ToolRegistry;

/// One tool invocation, captured for the run transcript.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallRecord {
    pub turn: usize,
    pub tool: String,
    pub arguments: serde_json::Value,
    /// Model-visible result (or error text, when `ok` is false).
    pub result: String,
    pub ok: bool,
    pub duration_ms: u128,
}

/// A completed agent run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentRun {
    /// The model's final natural-language answer.
    pub output: String,
    /// Turns consumed (one turn == one model completion).
    pub turns: usize,
    /// Every tool invocation, in order.
    pub tool_calls: Vec<ToolCallRecord>,
    /// Model that produced the final answer.
    pub model: String,
    pub duration_ms: u128,
}

/// Serializable envelope published to Kafka / returned over REST.
///
/// Failures are represented as data rather than as a transport error so a
/// consumer always receives a well-formed result message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunOutcome {
    pub ok: bool,
    pub output: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub turns: usize,
    pub model: String,
    pub tool_calls: Vec<ToolCallRecord>,
    pub duration_ms: u128,
    /// Correlation id echoed from the triggering message/request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
}

impl RunOutcome {
    pub fn from_result(result: Result<AgentRun>, correlation_id: Option<String>) -> Self {
        match result {
            Ok(run) => Self {
                ok: true,
                output: run.output,
                error: None,
                turns: run.turns,
                model: run.model,
                tool_calls: run.tool_calls,
                duration_ms: run.duration_ms,
                correlation_id,
            },
            Err(error) => Self {
                ok: false,
                output: String::new(),
                error: Some(error.to_string()),
                turns: 0,
                model: String::new(),
                tool_calls: Vec::new(),
                duration_ms: 0,
                correlation_id,
            },
        }
    }
}

/// The agent runtime: a brain plus a toolbelt plus a budget.
///
/// Cheap to clone (everything behind `Arc`), so every trigger shares one
/// instance instead of rebuilding clients per request.
#[derive(Clone)]
pub struct ReactLoop {
    brain: Arc<dyn Brain>,
    tools: Arc<ToolRegistry>,
    max_turns: usize,
    preamble: Arc<str>,
    temperature: Option<f64>,
    max_tokens: Option<u64>,
}

impl ReactLoop {
    pub fn new(brain: Arc<dyn Brain>, tools: Arc<ToolRegistry>, max_turns: usize) -> Self {
        Self {
            brain,
            tools,
            max_turns,
            preamble: Arc::from(""),
            temperature: None,
            max_tokens: None,
        }
    }

    pub fn with_preamble(mut self, preamble: impl AsRef<str>) -> Self {
        self.preamble = Arc::from(preamble.as_ref());
        self
    }

    pub fn with_temperature(mut self, temperature: Option<f64>) -> Self {
        self.temperature = temperature;
        self
    }

    pub fn with_max_tokens(mut self, max_tokens: Option<u64>) -> Self {
        self.max_tokens = max_tokens;
        self
    }

    pub fn max_turns(&self) -> usize {
        self.max_turns
    }

    /// Run the agent against a single prompt.
    pub async fn run(&self, prompt: impl Into<String>) -> Result<AgentRun> {
        self.run_with_history(vec![Message::user(prompt.into())])
            .await
    }

    /// Run the agent against an existing conversation.
    ///
    /// The final message is treated as the prompt.
    pub async fn run_with_history(&self, mut history: Vec<Message>) -> Result<AgentRun> {
        if history.is_empty() {
            return Err(MinionError::Llm("cannot run with an empty prompt".into()));
        }

        let started = Instant::now();
        let definitions: &[ToolDefinition] = self.tools.definitions();
        let mut tool_calls = Vec::new();

        for turn in 1..=self.max_turns {
            debug!(turn, max_turns = self.max_turns, "requesting completion");

            let content = self
                .brain
                .complete(BrainRequest {
                    preamble: &self.preamble,
                    history: &history,
                    tools: definitions,
                    temperature: self.temperature,
                    max_tokens: self.max_tokens,
                })
                .await?;

            if content.is_empty() {
                return Err(MinionError::Llm(
                    "provider returned an empty completion".into(),
                ));
            }

            // Partition this turn into "things to say" and "things to do".
            let mut text = String::new();
            let mut requested = Vec::new();
            for block in &content {
                match block {
                    AssistantContent::Text(t) => {
                        if !text.is_empty() {
                            text.push('\n');
                        }
                        text.push_str(&t.text);
                    }
                    AssistantContent::ToolCall(call) => requested.push(call.clone()),
                    // Reasoning and image blocks are preserved in history (via
                    // `content` below) but are not terminal output.
                    _ => {}
                }
            }

            // No tool calls => the model is done talking to the world.
            if requested.is_empty() {
                let duration_ms = started.elapsed().as_millis();
                info!(
                    turns = turn,
                    tool_calls = tool_calls.len(),
                    duration_ms,
                    "agent run complete"
                );
                return Ok(AgentRun {
                    output: text,
                    turns: turn,
                    tool_calls,
                    model: self.brain.model_name().to_string(),
                    duration_ms,
                });
            }

            // Record the assistant's turn verbatim so the provider sees a
            // well-formed call/result pairing on the next request.
            history.push(Message::Assistant {
                id: None,
                content: OneOrMany::many(content.clone())
                    .map_err(|e| MinionError::Llm(format!("empty assistant content: {e}")))?,
            });

            // Independent tool calls in the same turn have no ordering
            // relationship, so run them concurrently and keep the wall-clock
            // cost of a turn at the slowest tool rather than their sum.
            let futures = requested.iter().map(|call| {
                let tools = Arc::clone(&self.tools);
                let name = call.function.name.clone();
                let arguments = call.function.arguments.clone();
                async move {
                    let started = Instant::now();
                    let result = tools.invoke(&name, arguments.clone()).await;
                    (name, arguments, result, started.elapsed().as_millis())
                }
            });
            let results = futures::future::join_all(futures).await;

            for (call, (name, arguments, result, duration_ms)) in requested.iter().zip(results) {
                let (payload, ok) = match result {
                    Ok(output) => (output, true),
                    Err(error) => {
                        // Deliberately non-fatal: hand the failure to the model.
                        warn!(tool = %name, error = %error, "tool call failed; reporting to model");
                        (error.as_tool_feedback(), false)
                    }
                };

                tool_calls.push(ToolCallRecord {
                    turn,
                    tool: name,
                    arguments,
                    result: payload.clone(),
                    ok,
                    duration_ms,
                });

                // Correlate by the provider's call id; some providers use a
                // separate `call_id`, so prefer it when present.
                let id = call.call_id.clone().unwrap_or_else(|| call.id.clone());
                history.push(Message::tool_result(id, payload));
            }
        }

        warn!(
            max_turns = self.max_turns,
            "agent exhausted its turn budget"
        );
        Err(MinionError::MaxTurnsExceeded {
            max_turns: self.max_turns,
        })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::llm::engine::testing::ScriptedBrain;
    use crate::tools::registry::testing::EchoTool;

    fn text_turn(text: &str) -> Result<Vec<AssistantContent>> {
        Ok(vec![AssistantContent::text(text)])
    }

    fn call_turn(id: &str, tool: &str, args: serde_json::Value) -> Result<Vec<AssistantContent>> {
        Ok(vec![AssistantContent::tool_call(id, tool, args)])
    }

    fn loop_with(brain: Arc<ScriptedBrain>, registry: ToolRegistry, max_turns: usize) -> ReactLoop {
        ReactLoop::new(brain, Arc::new(registry), max_turns).with_preamble("be useful")
    }

    #[tokio::test]
    async fn plain_text_answer_terminates_in_one_turn() {
        let brain = Arc::new(ScriptedBrain::new("m", vec![text_turn("all done")]));
        let agent = loop_with(brain.clone(), ToolRegistry::new(), 5);

        let run = agent.run("do a thing").await.expect("run succeeds");

        assert_eq!(run.output, "all done");
        assert_eq!(run.turns, 1);
        assert!(run.tool_calls.is_empty());
        assert_eq!(brain.call_count(), 1);
    }

    #[tokio::test]
    async fn tool_call_is_executed_and_result_fed_back() {
        let tool = Arc::new(EchoTool::new("lookup"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                call_turn("call-1", "lookup", serde_json::json!({"q": "acme"})),
                text_turn("found acme"),
            ],
        ));
        let agent = loop_with(brain.clone(), registry, 5);

        let run = agent.run("look up acme").await.expect("run succeeds");

        assert_eq!(run.output, "found acme");
        assert_eq!(run.turns, 2, "one turn to call, one to answer");
        assert_eq!(tool.call_count(), 1);
        assert_eq!(run.tool_calls.len(), 1);
        assert!(run.tool_calls[0].ok);
        assert_eq!(run.tool_calls[0].tool, "lookup");
        assert_eq!(run.tool_calls[0].turn, 1);

        // The second completion must have seen prompt + assistant turn + result.
        let histories = brain.seen_histories.lock().unwrap();
        assert_eq!(histories[0].len(), 1, "first turn sees only the prompt");
        assert_eq!(
            histories[1].len(),
            3,
            "second turn must see prompt, assistant tool call, and tool result"
        );
        assert!(
            matches!(histories[1][1], Message::Assistant { .. }),
            "assistant turn must be replayed so the provider can pair call/result"
        );
    }

    #[tokio::test]
    async fn tool_schemas_are_advertised_to_the_model() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("alpha")));
        registry.register_dyn(Arc::new(EchoTool::new("beta")));

        let brain = Arc::new(ScriptedBrain::new("m", vec![text_turn("done")]));
        let agent = loop_with(brain.clone(), registry, 5);
        agent.run("go").await.expect("run succeeds");

        let seen = brain.seen_tools.lock().unwrap();
        assert_eq!(seen[0], vec!["alpha".to_string(), "beta".to_string()]);
    }

    #[tokio::test]
    async fn failing_tool_is_reported_to_the_model_rather_than_aborting() {
        let tool = Arc::new(EchoTool::failing("flaky", "connection refused"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                call_turn("c1", "flaky", serde_json::json!({})),
                text_turn("recovered without the tool"),
            ],
        ));
        let agent = loop_with(brain.clone(), registry, 5);

        let run = agent.run("try it").await.expect("run must not abort");

        assert_eq!(run.output, "recovered without the tool");
        assert_eq!(run.tool_calls.len(), 1);
        assert!(!run.tool_calls[0].ok);
        assert!(run.tool_calls[0].result.contains("connection refused"));

        // And the model must actually have been told.
        let histories = brain.seen_histories.lock().unwrap();
        let last = histories[1].last().unwrap();
        assert!(matches!(last, Message::User { .. }));
    }

    #[tokio::test]
    async fn unknown_tool_is_reported_to_the_model_rather_than_aborting() {
        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                call_turn("c1", "does_not_exist", serde_json::json!({})),
                text_turn("ok, different plan"),
            ],
        ));
        let agent = loop_with(brain.clone(), ToolRegistry::new(), 5);

        let run = agent
            .run("go")
            .await
            .expect("hallucinated tools are survivable");

        assert_eq!(run.output, "ok, different plan");
        assert!(!run.tool_calls[0].ok);
        assert!(run.tool_calls[0].result.contains("unknown tool"));
    }

    #[tokio::test]
    async fn max_turns_is_enforced_by_the_runtime() {
        let tool = Arc::new(EchoTool::new("spin"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        // A model that never stops calling tools.
        let brain = Arc::new(ScriptedBrain::new(
            "m",
            (0..50)
                .map(|i| call_turn(&format!("c{i}"), "spin", serde_json::json!({})))
                .collect(),
        ));
        let agent = loop_with(brain.clone(), registry, 3);

        let err = agent.run("loop forever").await.expect_err("must be capped");

        assert!(matches!(
            err,
            MinionError::MaxTurnsExceeded { max_turns: 3 }
        ));
        assert_eq!(brain.call_count(), 3, "exactly the budget, no more");
        assert_eq!(tool.call_count(), 3);
    }

    #[tokio::test]
    async fn parallel_tool_calls_in_one_turn_all_execute() {
        let alpha = Arc::new(EchoTool::new("alpha"));
        let beta = Arc::new(EchoTool::new("beta"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(alpha.clone());
        registry.register_dyn(beta.clone());

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                Ok(vec![
                    AssistantContent::tool_call("c1", "alpha", serde_json::json!({"n": 1})),
                    AssistantContent::tool_call("c2", "beta", serde_json::json!({"n": 2})),
                ]),
                text_turn("both done"),
            ],
        ));
        let agent = loop_with(brain.clone(), registry, 5);

        let run = agent.run("fan out").await.expect("run succeeds");

        assert_eq!(run.output, "both done");
        assert_eq!(alpha.call_count(), 1);
        assert_eq!(beta.call_count(), 1);
        assert_eq!(run.tool_calls.len(), 2);
        // Both results must reach the model, one message each.
        let histories = brain.seen_histories.lock().unwrap();
        assert_eq!(histories[1].len(), 4, "prompt + assistant + 2 tool results");
    }

    #[tokio::test]
    async fn text_alongside_tool_calls_does_not_terminate_the_run() {
        // Models often narrate ("I'll check the DB...") while calling a tool.
        // Treating that narration as the final answer would end the run early.
        let tool = Arc::new(EchoTool::new("db"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                Ok(vec![
                    AssistantContent::text("Let me check the database."),
                    AssistantContent::tool_call("c1", "db", serde_json::json!({})),
                ]),
                text_turn("the real answer"),
            ],
        ));
        let agent = loop_with(brain, registry, 5);

        let run = agent.run("check").await.expect("run succeeds");
        assert_eq!(run.output, "the real answer");
        assert_eq!(tool.call_count(), 1);
    }

    #[tokio::test]
    async fn provider_error_aborts_the_run() {
        // Unlike tool failures, a provider failure is not something the model
        // can recover from -- there is no model left to talk to.
        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![Err(MinionError::Llm("401 unauthorized".into()))],
        ));
        let agent = loop_with(brain, ToolRegistry::new(), 5);

        let err = agent.run("go").await.expect_err("must propagate");
        assert!(err.to_string().contains("401 unauthorized"));
    }

    #[tokio::test]
    async fn empty_prompt_is_rejected() {
        let brain = Arc::new(ScriptedBrain::always_text("m", "x"));
        let agent = loop_with(brain, ToolRegistry::new(), 5);
        assert!(agent.run_with_history(vec![]).await.is_err());
    }

    #[test]
    fn run_outcome_serializes_failures_as_data() {
        let outcome = RunOutcome::from_result(
            Err(MinionError::MaxTurnsExceeded { max_turns: 4 }),
            Some("corr-7".into()),
        );
        assert!(!outcome.ok);
        let json = serde_json::to_value(&outcome).expect("serializes");
        assert_eq!(json["ok"], false);
        assert_eq!(json["correlation_id"], "corr-7");
        assert!(json["error"].as_str().unwrap().contains("max turns"));
    }
}
