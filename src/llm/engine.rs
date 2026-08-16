//! The completion boundary.
//!
//! [`Brain`] is the seam between the ReAct loop and an actual model provider.
//! The loop only ever sees this trait, which buys two things:
//!
//!   * **Testability** -- the loop is driven in tests by a scripted brain, so
//!     every branch (tool dispatch, turn budget, malformed args, provider
//!     failure) is exercised with zero network calls.
//!   * **Provider agnosticism** -- OpenAI chat-completions, the OpenAI
//!     Responses API, DeepSeek, and vLLM are all just different `Brain` impls.

use async_trait::async_trait;
use rig_core::completion::{
    AssistantContent, CompletionModel, CompletionRequestBuilder, Message, ToolDefinition,
};

use crate::error::{MinionError, Result};

/// One completion turn's worth of input.
///
/// Borrows the history rather than cloning it: the loop owns a single growing
/// `Vec<Message>` and hands out a view of it each turn.
#[derive(Debug, Clone)]
pub struct BrainRequest<'a> {
    /// System preamble.
    pub preamble: &'a str,
    /// Full conversation so far. The final element is treated as the prompt.
    pub history: &'a [Message],
    /// Tool definitions advertised to the model this turn.
    pub tools: &'a [ToolDefinition],
    pub temperature: Option<f64>,
    pub max_tokens: Option<u64>,
}

/// A model that can produce one assistant turn.
#[async_trait]
pub trait Brain: Send + Sync {
    /// Human-readable model identifier, used in logs and run metadata.
    fn model_name(&self) -> &str;

    /// Execute a single completion turn.
    ///
    /// Returns the assistant's content blocks: any mix of text, reasoning, and
    /// tool calls. Interpreting them is the loop's job, not the provider's.
    async fn complete(&self, request: BrainRequest<'_>) -> Result<Vec<AssistantContent>>;
}

/// Adapter turning any `rig` [`CompletionModel`] into a [`Brain`].
///
/// # A note on F4, and why this type does not cache
///
/// `docs/optimization-plan.md` measures per-LLM-call CPU rising 4.00 → 6.35 ms
/// as a conversation grows from 3 to 17 messages, and attributes the
/// super-linear part to the deep copies taken here: the whole history and every
/// tool schema, cloned on every turn. The proposed fix was to cache the tool
/// definitions, which never change, and to borrow the history if `rig` allowed
/// it.
///
/// **Neither is available at `rig-core` 0.41, and the reason is worth recording
/// so it is not re-derived.** Both builder methods take ownership:
///
/// ```text
/// pub fn messages(self, messages: impl IntoIterator<Item = Message>) -> Self
/// pub fn tools(self, tools: Vec<ToolDefinition>) -> Self
/// ```
///
/// A cached `Arc<Vec<ToolDefinition>>` still has to be deep-cloned to satisfy
/// `tools(Vec<_>)`, so caching would add a mutex and a comparison and save
/// nothing — a fix that measures as a small regression is worse than the
/// problem. The same argument rules out `Vec<Arc<Message>>` for the history,
/// which the plan already flags: `(*arc).clone()` copies exactly as before.
///
/// What remains true: the conversation genuinely is re-sent to the provider
/// every turn, so serializing it every turn is inherent. Only the *extra* copy
/// in front of that serialization is waste, and removing it needs a borrowing
/// API upstream. `benches/agent.rs::turn_cpu_scaling` and
/// `tests/footprint.rs::turn_cpu_scaling_is_flat` measure the curve, so the day
/// `rig` gains `messages(impl IntoIterator<Item = &Message>)` the win is
/// visible rather than assumed.
pub struct RigBrain<M: CompletionModel> {
    model: M,
    model_name: String,
}

impl<M: CompletionModel> RigBrain<M> {
    pub fn new(model: M, model_name: impl Into<String>) -> Self {
        Self {
            model,
            model_name: model_name.into(),
        }
    }
}

#[async_trait]
impl<M> Brain for RigBrain<M>
where
    M: CompletionModel + Send + Sync + 'static,
{
    fn model_name(&self) -> &str {
        &self.model_name
    }

    async fn complete(&self, request: BrainRequest<'_>) -> Result<Vec<AssistantContent>> {
        // rig's builder treats the last message as the prompt and everything
        // handed to `.messages()` as prior history, so split accordingly.
        let (prompt, prior) = request
            .history
            .split_last()
            .ok_or_else(|| MinionError::Llm("cannot complete with an empty history".into()))?;

        // Both clones are forced by rig's builder, which consumes owned values.
        // See the type-level note on F4 above before "optimizing" either one.
        let mut builder = CompletionRequestBuilder::new(self.model.clone(), prompt.clone())
            .messages(prior.iter().cloned())
            .tools(request.tools.to_vec());

        if !request.preamble.is_empty() {
            builder = builder.preamble(request.preamble.to_string());
        }
        builder = builder
            .temperature_opt(request.temperature)
            .max_tokens_opt(request.max_tokens);

        let response = self
            .model
            .completion(builder.build())
            .await
            .map_err(|e| MinionError::Llm(e.to_string()))?;

        Ok(response.choice.into_iter().collect())
    }
}

/// A [`Brain`] that tries a primary model and falls back to a second one.
///
/// Only *transport/provider* failures trigger the fallback. A successful
/// completion is never second-guessed, and the fallback is attempted once --
/// this is a resilience mechanism, not a retry storm.
pub struct FallbackBrain {
    primary: std::sync::Arc<dyn Brain>,
    fallback: std::sync::Arc<dyn Brain>,
}

impl FallbackBrain {
    pub fn new(primary: std::sync::Arc<dyn Brain>, fallback: std::sync::Arc<dyn Brain>) -> Self {
        Self { primary, fallback }
    }
}

#[async_trait]
impl Brain for FallbackBrain {
    fn model_name(&self) -> &str {
        self.primary.model_name()
    }

    async fn complete(&self, request: BrainRequest<'_>) -> Result<Vec<AssistantContent>> {
        match self.primary.complete(request.clone()).await {
            Ok(content) => Ok(content),
            Err(primary_err) => {
                tracing::warn!(
                    error = %primary_err,
                    primary = self.primary.model_name(),
                    fallback = self.fallback.model_name(),
                    "primary model failed; falling back"
                );
                self.fallback.complete(request).await.map_err(|fallback_err| {
                    // Surface both failures: knowing only about the fallback
                    // makes production incidents needlessly hard to diagnose.
                    MinionError::Llm(format!(
                        "primary ({}) failed: {primary_err}; fallback ({}) failed: {fallback_err}",
                        self.primary.model_name(),
                        self.fallback.model_name()
                    ))
                })
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Test doubles
// ---------------------------------------------------------------------------

/// Scripted [`Brain`] implementations used by the loop and trigger tests.
///
/// Compiled for tests only -- it must never be reachable from a release binary.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Replays a fixed script of turns, one per call.
    ///
    /// Also records the history it was handed each turn, which is how the loop
    /// tests assert that tool results are actually fed back to the model.
    pub struct ScriptedBrain {
        name: String,
        script: Mutex<std::collections::VecDeque<Result<Vec<AssistantContent>>>>,
        pub calls: AtomicUsize,
        pub seen_histories: Mutex<Vec<Vec<Message>>>,
        pub seen_tools: Mutex<Vec<Vec<String>>>,
        /// The system preamble sent each turn -- what the model was told
        /// before it saw anything the run itself produced.
        pub seen_preambles: Mutex<Vec<String>>,
        /// Whether to record what each turn was handed.
        ///
        /// **On for tests, off for benchmarks, and the distinction matters.**
        /// Recording deep-clones the whole history every turn *and keeps every
        /// copy*, so the double is O(n^2) in the same quantity the loop is
        /// being measured for. A benchmark that leaves this on is measuring the
        /// harness: `turn_cpu_scaling_is_flat` read **+482%** with recording on
        /// against a true figure a fraction of that.
        ///
        /// This is the same trap §9.5 of `docs/optimization-plan.md` records
        /// under "one test was discarded as invalid" -- control for the rig
        /// before trusting the result.
        record: bool,
    }

    impl ScriptedBrain {
        pub fn new(name: &str, script: Vec<Result<Vec<AssistantContent>>>) -> Self {
            Self {
                name: name.to_string(),
                script: Mutex::new(script.into()),
                calls: AtomicUsize::new(0),
                seen_histories: Mutex::new(Vec::new()),
                seen_tools: Mutex::new(Vec::new()),
                seen_preambles: Mutex::new(Vec::new()),
                record: true,
            }
        }

        /// The same brain, recording nothing.
        ///
        /// For benchmarks and any measurement of per-turn cost. See `record`.
        pub fn quiet(name: &str, script: Vec<Result<Vec<AssistantContent>>>) -> Self {
            Self {
                record: false,
                ..Self::new(name, script)
            }
        }

        /// A brain that always answers with the same final text.
        pub fn always_text(name: &str, text: &str) -> Self {
            Self::new(name, vec![Ok(vec![AssistantContent::text(text)])])
        }

        /// A brain that always fails, for exercising fallback paths.
        pub fn always_failing(name: &str, message: &str) -> Self {
            Self::new(name, vec![Err(MinionError::Llm(message.into()))])
        }

        pub fn call_count(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl Brain for ScriptedBrain {
        fn model_name(&self) -> &str {
            &self.name
        }

        async fn complete(&self, request: BrainRequest<'_>) -> Result<Vec<AssistantContent>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.record {
                self.seen_histories
                    .lock()
                    .unwrap()
                    .push(request.history.to_vec());
                self.seen_preambles
                    .lock()
                    .unwrap()
                    .push(request.preamble.to_string());
                self.seen_tools.lock().unwrap().push(
                    request
                        .tools
                        .iter()
                        .map(|t| t.name.clone())
                        .collect::<Vec<_>>(),
                );
            }

            let mut script = self.script.lock().unwrap();
            match script.pop_front() {
                Some(turn) => turn,
                // Exhausting the script means the loop ran more turns than the
                // test expected; keep it deterministic by always terminating.
                None => Ok(vec![AssistantContent::text(
                    "script exhausted: final answer",
                )]),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::ScriptedBrain;
    use super::*;
    use std::sync::Arc;

    fn req<'a>(history: &'a [Message], tools: &'a [ToolDefinition]) -> BrainRequest<'a> {
        BrainRequest {
            preamble: "sys",
            history,
            tools,
            temperature: None,
            max_tokens: None,
        }
    }

    #[tokio::test]
    async fn fallback_is_not_used_when_primary_succeeds() {
        let primary = Arc::new(ScriptedBrain::always_text("primary", "ok"));
        let fallback = Arc::new(ScriptedBrain::always_text("fallback", "nope"));
        let brain = FallbackBrain::new(primary.clone(), fallback.clone());

        let history = vec![Message::user("hi")];
        let out = brain.complete(req(&history, &[])).await.expect("succeeds");

        assert!(matches!(out[0], AssistantContent::Text(_)));
        assert_eq!(primary.call_count(), 1);
        assert_eq!(fallback.call_count(), 0, "fallback must stay untouched");
    }

    #[tokio::test]
    async fn fallback_takes_over_when_primary_fails() {
        let primary = Arc::new(ScriptedBrain::always_failing("primary", "503 upstream"));
        let fallback = Arc::new(ScriptedBrain::always_text("fallback", "recovered"));
        let brain = FallbackBrain::new(primary.clone(), fallback.clone());

        let history = vec![Message::user("hi")];
        let out = brain.complete(req(&history, &[])).await.expect("recovers");

        match &out[0] {
            AssistantContent::Text(t) => assert_eq!(t.text, "recovered"),
            other => panic!("expected text, got {other:?}"),
        }
        assert_eq!(fallback.call_count(), 1);
    }

    #[tokio::test]
    async fn both_failures_are_reported_together() {
        let primary = Arc::new(ScriptedBrain::always_failing("primary", "503 upstream"));
        let fallback = Arc::new(ScriptedBrain::always_failing("fallback", "429 rate limit"));
        let brain = FallbackBrain::new(primary, fallback);

        let history = vec![Message::user("hi")];
        let err = brain.complete(req(&history, &[])).await.expect_err("fails");
        let msg = err.to_string();
        // Diagnosing an outage needs both sides, not just the last one.
        assert!(msg.contains("503 upstream"), "missing primary cause: {msg}");
        assert!(
            msg.contains("429 rate limit"),
            "missing fallback cause: {msg}"
        );
    }
}
