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
//! * **Nothing in a run may grow without a bound.** History, tool output, and
//!   the transcript all have ceilings, because this process is expected to run
//!   for weeks and a per-turn allocation that is never reclaimed is a leak
//!   whatever the allocator says.
//! * **Nothing in a run may wait forever.** Every turn passes a checkpoint that
//!   enforces the run deadline and honours operator pause/stop, and every tool
//!   call carries its own timeout.

use std::sync::Arc;
use std::time::Duration;

use rig_core::OneOrMany;
use rig_core::completion::message::{Text, UserContent};
use rig_core::completion::{AssistantContent, Message, ToolDefinition};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::config::RuntimeConfig;
use crate::control::RunControl;
use crate::error::{MinionError, Result};
use crate::id::InstanceId;
use crate::llm::engine::{Brain, BrainRequest};
use crate::monitor::trace::{RunTrace, TraceBus};
use crate::skills::SkillLibrary;
use crate::tools::registry::ToolRegistry;

/// Marker left in place of turns dropped by compaction.
const ELISION_NOTICE: &str = "[earlier turns were omitted to stay within the context budget; \
     rely on the summary of results above and the original task]";

/// The hard ceilings that keep one run's memory flat.
///
/// These are not tuning knobs for output quality -- they are the difference
/// between a daemon that holds steady for a month and one that is OOM-killed
/// on a Sunday. A model that keeps calling a tool returning 10 MB of JSON will
/// otherwise put every byte of it into a history that is re-sent every turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLimits {
    /// Messages retained in the conversation before compaction.
    pub max_history_messages: usize,
    /// Bytes of any one tool result handed back to the model.
    pub max_tool_result_bytes: usize,
    /// Tool invocations retained in the run transcript.
    pub max_transcript_calls: usize,
}

impl Default for RunLimits {
    fn default() -> Self {
        Self {
            max_history_messages: 40,
            max_tool_result_bytes: 8 * 1024,
            max_transcript_calls: 100,
        }
    }
}

impl From<&RuntimeConfig> for RunLimits {
    fn from(config: &RuntimeConfig) -> Self {
        Self {
            max_history_messages: config.max_history_messages,
            max_tool_result_bytes: config.max_tool_result_bytes,
            max_transcript_calls: config.max_transcript_calls,
        }
    }
}

/// Whether this message is a tool result.
///
/// `rig` models a tool result as a `User` message carrying a `ToolResult`
/// block, so the check has to look inside rather than match the variant.
fn is_tool_result(message: &Message) -> bool {
    match message {
        Message::User { content } => content
            .iter()
            .any(|block| matches!(block, UserContent::ToolResult(_))),
        _ => false,
    }
}

/// Drop the oldest turns once the history exceeds `max` messages.
///
/// Two invariants make this safe to do mid-run:
///
///   * the original task always survives, because a model that forgets what it
///     was asked will confidently finish the wrong job;
///   * the window never begins with a tool result, because providers reject a
///     result whose originating tool call is absent -- dropping the call and
///     keeping the result turns compaction into a 400 on the next turn.
fn compact_history(history: &mut Vec<Message>, max: usize) -> usize {
    if history.len() <= max || max < 2 {
        return 0;
    }

    // One slot for the original task, one for the elision notice.
    let keep = max.saturating_sub(2).max(1);
    let mut start = history.len() - keep;

    // Never start the window on an orphaned tool result.
    while start < history.len() && is_tool_result(&history[start]) {
        start += 1;
    }

    // A window that was *entirely* tool results would have thrown away the
    // newest exchange -- exactly the information the model just paid for. Back
    // up to the assistant turn that owns them instead, overshooting the budget
    // by a message or two rather than losing the latest results.
    if start >= history.len() {
        start = history.len() - 1;
        while start > 1 && is_tool_result(&history[start]) {
            start -= 1;
        }
    }

    let dropped = start - 1;
    if dropped == 0 {
        return 0;
    }

    let mut compacted = Vec::with_capacity(history.len() - dropped + 1);
    compacted.push(history[0].clone());
    compacted.push(Message::user(ELISION_NOTICE));
    compacted.extend(history.drain(start..));
    *history = compacted;

    dropped
}

/// Cap a tool result at `max_bytes`, telling the model what it is missing.
///
/// Silent truncation would have the model reason confidently from a fragment;
/// the suffix is what lets it decide to narrow its query instead.
fn truncate_result(text: String, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text;
    }
    // Never split a UTF-8 sequence: the result goes straight into JSON.
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let total = text.len();
    let mut truncated = text;
    truncated.truncate(end);
    truncated.push_str(&format!(
        "\n[truncated: showing {end} of {total} bytes; narrow the request to see more]"
    ));
    truncated
}

/// Render the conversation the way it will reach the provider, newest first,
/// stopping once `budget` bytes have been spent.
///
/// The console shows this verbatim, because "what did we actually send" is the
/// question a prompt bug is answered by, and a summary of the messages is
/// exactly the thing that hides the bug. Serialization is by `serde`, so the
/// shape matches the wire format rather than a hand-written approximation.
///
/// Two deliberate departures from the obvious implementation, both from F3:
///
/// * **Newest first, to a budget.** The bus clips this to a couple of KB, and
///   the old version serialized the entire history -- up to ~320 KB at the
///   shipped limits -- to keep the first 2 KB of it. Worse, it kept the wrong
///   end: the head of a conversation is the part the reader already knows.
/// * **`to_string`, not `to_string_pretty`.** Indentation is roughly a third of
///   the bytes and all of it is presentation, which the console can apply
///   client-side.
fn render_request(preamble: &str, history: &[Message], budget: usize) -> String {
    let mut rendered = String::new();
    if !preamble.is_empty() {
        rendered.push_str("[system]\n");
        rendered.push_str(preamble);
        rendered.push_str("\n\n");
    }

    // Walk backwards accumulating messages until the budget is spent, then
    // present them in conversation order.
    let mut chosen: Vec<&Message> = Vec::new();
    let mut spent = rendered.len();
    for message in history.iter().rev() {
        let encoded = render_messages(std::slice::from_ref(message));
        if spent + encoded.len() > budget && !chosen.is_empty() {
            rendered.push_str(&format!(
                "[... {} earlier message(s) not shown]\n",
                history.len() - chosen.len()
            ));
            break;
        }
        spent += encoded.len();
        chosen.push(message);
    }
    chosen.reverse();

    for message in chosen {
        rendered.push_str(&render_messages(std::slice::from_ref(message)));
        rendered.push('\n');
    }
    rendered
}

/// Messages as JSON, falling back to `Debug` for anything that will not
/// serialize -- a trace event that is hard to read still beats one that is
/// missing.
fn render_messages(history: &[Message]) -> String {
    serde_json::to_string(history).unwrap_or_else(|_| format!("{history:?}"))
}

/// Mutable state threaded through the turn loop.
///
/// Grouped into one struct so the terminal trace event can report how far a run
/// got even when it ends in an error, where there is no `AgentRun` to ask.
#[derive(Debug, Default)]
struct RunProgress {
    /// Highest turn reached.
    turns: usize,
    tool_calls: std::collections::VecDeque<ToolCallRecord>,
    dropped_tool_calls: usize,
    compacted_messages: usize,
}

/// One tool invocation, captured for the run transcript.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallRecord {
    pub turn: usize,
    pub tool: String,
    pub arguments: serde_json::Value,
    /// The first [`TRANSCRIPT_PREVIEW_BYTES`] of the model-visible result (or
    /// of the error text, when `ok` is false).
    ///
    /// F11: this used to be the whole payload, duplicating bytes the
    /// conversation history already held -- up to 800 KB per run at the shipped
    /// limits, multiplied by every in-flight run, and serialized into every
    /// response envelope. The transcript answers "what did it do"; the history
    /// answers "what did it see".
    pub result: String,
    /// Size of the untruncated result, so a preview is never mistaken for the
    /// whole thing.
    #[serde(default)]
    pub result_bytes: usize,
    pub ok: bool,
    pub duration_ms: u128,
}

/// Bytes of a tool result retained in the run transcript.
///
/// Enough to see which query ran and how it began to go wrong; small enough
/// that a 100-call transcript is tens of kilobytes rather than most of a
/// megabyte.
pub const TRANSCRIPT_PREVIEW_BYTES: usize = 512;

/// First `max_bytes` of `text`, on a char boundary, marked when shortened.
fn preview_of(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n[transcript preview: {} of {} bytes; the model saw the full result]",
        &text[..end],
        end,
        text.len()
    )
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
    /// Tool calls dropped from the transcript by the retention cap. Reported
    /// rather than hidden, so a truncated transcript is never mistaken for a
    /// complete one.
    #[serde(default)]
    pub dropped_tool_calls: usize,
    /// History messages compacted away during the run.
    #[serde(default)]
    pub compacted_messages: usize,
    /// Skills the operator named with `/<name>` in the prompt, whose
    /// instructions were inlined before the first turn. Empty when the prompt
    /// carried no command. See [`crate::skills::invoke`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invoked_skills: Vec<String>,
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
    /// Which agent instance produced this. With several workers in one
    /// container and several containers on one topic, a result that cannot be
    /// traced to an instance cannot be debugged.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    /// Which worker within that instance.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dropped_tool_calls: usize,
    /// Procedures the prompt invoked by name. Whether the runbook was actually
    /// followed is the first question asked of an incident writeup, so the
    /// answer travels with the result rather than staying in the logs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invoked_skills: Vec<String>,
}

fn is_zero(value: &usize) -> bool {
    *value == 0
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
                agent_id: None,
                worker: None,
                dropped_tool_calls: run.dropped_tool_calls,
                invoked_skills: run.invoked_skills,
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
                agent_id: None,
                worker: None,
                dropped_tool_calls: 0,
                invoked_skills: Vec::new(),
            },
        }
    }

    /// Stamp the producing agent onto the envelope.
    pub fn from_agent(mut self, agent_id: impl Into<String>, worker: impl Into<String>) -> Self {
        self.agent_id = Some(agent_id.into());
        self.worker = Some(worker.into());
        self
    }

    /// Whether this failure is worth retrying at the transport layer.
    pub fn is_retryable(&self) -> bool {
        !self.ok
            && self
                .error
                .as_deref()
                .is_some_and(|e| e.contains("timed out") || e.contains("circuit breaker open"))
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
    limits: RunLimits,
    /// Deadline for one tool call.
    tool_timeout: Duration,
    /// Wall-clock deadline for the whole run. `None` disables it.
    run_timeout: Option<Duration>,
    /// Live debug stream. Every run publishes its reasoning, requests,
    /// completions, and tool traffic here for the web console to render.
    trace: Option<(Arc<TraceBus>, Arc<str>)>,
    /// The procedures this loop can resolve from a `/<name>` command in the
    /// prompt. `None` means an agent that has no skills, where a slash is only
    /// ever a path.
    skills: Option<Arc<SkillLibrary>>,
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
            limits: RunLimits::default(),
            tool_timeout: Duration::from_secs(60),
            run_timeout: None,
            trace: None,
            skills: None,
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

    pub fn with_limits(mut self, limits: RunLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn with_tool_timeout(mut self, timeout: Duration) -> Self {
        self.tool_timeout = timeout;
        self
    }

    pub fn with_run_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.run_timeout = timeout;
        self
    }

    /// Swap the brain, keeping every other setting.
    ///
    /// This is how one shared toolbelt serves workers routed to different
    /// models: the expensive parts (tool registry, clients, MCP sessions) are
    /// shared `Arc`s and only the brain differs.
    pub fn with_brain(mut self, brain: Arc<dyn Brain>) -> Self {
        self.brain = brain;
        self
    }

    /// Replace the toolbelt, e.g. with a policy-narrowed view.
    pub fn with_tools(mut self, tools: Arc<ToolRegistry>) -> Self {
        self.tools = tools;
        self
    }

    /// Publish this loop's runs to the live console stream, labelled with the
    /// worker's name so several agents in one process stay distinguishable.
    pub fn with_trace(mut self, bus: Arc<TraceBus>, worker: impl AsRef<str>) -> Self {
        self.trace = bus.is_enabled().then(|| (bus, Arc::from(worker.as_ref())));
        self
    }

    /// Let this loop resolve `/<name>` commands in the prompts it is given.
    ///
    /// Set from the *worker's* library, not the process-wide one: a worker
    /// scoped to two skills must not be able to invoke a third by name any more
    /// than it could load one. An empty library is stored as `None`, so an
    /// agent without skills keeps the no-op path.
    pub fn with_skills(mut self, skills: Arc<SkillLibrary>) -> Self {
        self.skills = (!skills.is_empty()).then_some(skills);
        self
    }

    pub fn with_max_turns(mut self, max_turns: usize) -> Self {
        self.max_turns = max_turns;
        self
    }

    pub fn max_turns(&self) -> usize {
        self.max_turns
    }

    pub fn limits(&self) -> RunLimits {
        self.limits
    }

    pub fn tools(&self) -> &Arc<ToolRegistry> {
        &self.tools
    }

    /// The procedures this loop resolves from `/<name>` in a prompt, if any.
    pub fn skills(&self) -> Option<&Arc<SkillLibrary>> {
        self.skills.as_ref()
    }

    /// The system preamble this loop sends every turn.
    pub fn preamble(&self) -> &str {
        &self.preamble
    }

    pub fn model_name(&self) -> &str {
        self.brain.model_name()
    }

    /// Run the agent against a single prompt.
    pub async fn run(&self, prompt: impl Into<String>) -> Result<AgentRun> {
        self.run_with_history(vec![Message::user(prompt.into())])
            .await
    }

    /// Run the agent under operator control, so it can be paused or stopped
    /// mid-flight.
    pub async fn run_controlled(
        &self,
        prompt: impl Into<String>,
        control: Arc<RunControl>,
    ) -> Result<AgentRun> {
        self.execute(vec![Message::user(prompt.into())], Some(control))
            .await
    }

    /// Run the agent against an existing conversation.
    ///
    /// The final message is treated as the prompt.
    pub async fn run_with_history(&self, history: Vec<Message>) -> Result<AgentRun> {
        self.execute(history, None).await
    }

    /// The loop proper.
    async fn execute(
        &self,
        mut history: Vec<Message>,
        control: Option<Arc<RunControl>>,
    ) -> Result<AgentRun> {
        if history.is_empty() {
            return Err(MinionError::Llm("cannot run with an empty prompt".into()));
        }

        // Before anything reaches a provider: an operator who typed
        // `/incident-triage` has already chosen the procedure, so it is
        // resolved here rather than offered to the model as a suggestion.
        let invoked_skills = self.expand_invocations(&mut history);

        let started = Instant::now();
        let deadline = self.run_timeout.map(|limit| started + limit);
        let definitions: &[ToolDefinition] = self.tools.definitions();

        // One trace handle per run: the console groups events by `run_id`, so
        // two workers running concurrently stay legible in one stream.
        let trace = self
            .trace
            .as_ref()
            .map(|(bus, worker)| bus.run(InstanceId::generate("run").as_str(), worker.as_ref()));
        if let Some(trace) = &trace {
            // Cloned into the closure rather than rendered here: with no
            // subscriber the clone is the only cost, and it is one message.
            let prompt = history.last().cloned();
            trace.run_start(
                self.brain.model_name(),
                self.max_turns,
                definitions.len(),
                move || match prompt {
                    Some(message) => render_messages(std::slice::from_ref(&message)),
                    None => String::new(),
                },
            );
        }

        let mut progress = RunProgress::default();
        let mut result = self
            .turns(
                &mut history,
                control,
                deadline,
                definitions,
                started,
                trace.as_ref(),
                &mut progress,
            )
            .await;

        if let Ok(run) = &mut result {
            run.invoked_skills = invoked_skills;
        }

        if let Some(trace) = &trace {
            let elapsed = started.elapsed().as_millis() as u64;
            match &result {
                Ok(run) => trace.run_end(true, run.turns, elapsed, &run.output),
                Err(error) => {
                    trace.run_end(false, progress.turns, elapsed, &error.to_string());
                }
            }
        }

        result
    }

    /// Rewrite the newest operator message so that any `/<name>` it contains
    /// arrives as the procedure itself.
    ///
    /// Only the newest one, and only when it is text the operator typed: a tool
    /// result full of log lines is not a place to go looking for commands, and
    /// an earlier turn's command was already expanded when it was new.
    fn expand_invocations(&self, history: &mut [Message]) -> Vec<String> {
        let Some(library) = self.skills.as_ref() else {
            return Vec::new();
        };
        let Some(message) = history
            .iter_mut()
            .rev()
            .find(|message| matches!(message, Message::User { .. }) && !is_tool_result(message))
        else {
            return Vec::new();
        };
        let Message::User { content } = message else {
            return Vec::new();
        };

        let mut blocks: Vec<UserContent> = content.iter().cloned().collect();
        let Some(text) = blocks.iter_mut().find_map(|block| match block {
            UserContent::Text(text) => Some(text),
            _ => None,
        }) else {
            return Vec::new();
        };

        let expansion = library.expand_invocations(&text.text);
        if expansion.is_empty() {
            return Vec::new();
        }

        if !expansion.unknown.is_empty() {
            // Usually a typo; occasionally a command from a runbook written
            // for a worker with a wider skill scope than this one.
            warn!(
                unknown = ?expansion.unknown,
                available = ?library.names(),
                "prompt named a skill command that does not exist"
            );
        }
        if !expansion.invoked.is_empty() {
            info!(
                skills = ?expansion.invoked,
                "skills invoked by name from the prompt"
            );
        }

        *text = Text::new(expansion.prompt);
        *content = match OneOrMany::many(blocks) {
            Ok(content) => content,
            // Unreachable: the blocks came from a non-empty `OneOrMany`.
            Err(_) => return Vec::new(),
        };
        expansion.invoked
    }

    /// The turn loop proper, split out so that [`Self::execute`] can publish a
    /// terminal trace event on every exit path -- including the error ones,
    /// which are exactly the runs an operator opens the console to understand.
    #[allow(clippy::too_many_arguments)]
    async fn turns(
        &self,
        history: &mut Vec<Message>,
        control: Option<Arc<RunControl>>,
        deadline: Option<Instant>,
        definitions: &[ToolDefinition],
        started: Instant,
        trace: Option<&RunTrace>,
        progress: &mut RunProgress,
    ) -> Result<AgentRun> {
        for turn in 1..=self.max_turns {
            progress.turns = turn;
            // One place enforces all three ways a run can be told to stop:
            // an operator command, a stalled control channel, and the clock.
            if let Some(control) = &control {
                control.checkpoint().await?;
            }
            self.check_deadline(deadline, turn)?;

            debug!(turn, max_turns = self.max_turns, "requesting completion");

            // Compaction happens before the request, so the bound applies to
            // what is actually sent rather than to what we happen to retain.
            let compacted = compact_history(history, self.limits.max_history_messages);
            progress.compacted_messages += compacted;

            if let Some(trace) = trace {
                trace.turn(turn, self.max_turns, history.len());
                if compacted > 0 {
                    trace.note(
                        Some(turn),
                        format!("compacted {compacted} message(s) out of the context"),
                    );
                }
                // The exact conversation the provider is about to see, which is
                // the one thing a log of "the agent did X" can never tell you.
                //
                // F3: this used to serialize the whole history, every turn,
                // unconditionally -- 15% of a run's CPU for a stream that
                // usually had no readers. The work now happens inside the
                // closure, which the bus invokes only when someone is watching,
                // and only up to the ceiling the bus will retain anyway.
                if trace.wants_detail() {
                    let preamble = Arc::clone(&self.preamble);
                    let budget = trace.max_detail_bytes();
                    let snapshot = history.clone();
                    trace.llm_request(
                        turn,
                        self.brain.model_name(),
                        history.len(),
                        move || render_request(&preamble, &snapshot, budget),
                    );
                } else {
                    trace.llm_request(turn, self.brain.model_name(), history.len(), String::new);
                }
            }

            let call_started = Instant::now();
            let content = self.complete_within(deadline, history, definitions).await?;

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

            if let Some(trace) = trace {
                let names: Vec<String> = requested
                    .iter()
                    .map(|call| call.function.name.clone())
                    .collect();
                trace.llm_response(
                    turn,
                    &text,
                    &names,
                    call_started.elapsed().as_millis() as u64,
                );
            }

            // No tool calls => the model is done talking to the world.
            if requested.is_empty() {
                let duration_ms = started.elapsed().as_millis();
                info!(
                    turns = turn,
                    tool_calls = progress.tool_calls.len(),
                    duration_ms,
                    "agent run complete"
                );
                return Ok(AgentRun {
                    output: text,
                    turns: turn,
                    // `AgentRun` is a serialized envelope, so the deque is
                    // converted back to a `Vec` exactly once, at the end.
                    tool_calls: std::mem::take(&mut progress.tool_calls).into(),
                    model: self.brain.model_name().to_string(),
                    duration_ms,
                    dropped_tool_calls: progress.dropped_tool_calls,
                    compacted_messages: progress.compacted_messages,
                    // Stamped by `execute`, which is where the prompt was
                    // expanded; the turn loop never sees a skill.
                    invoked_skills: Vec::new(),
                });
            }

            // Record the assistant's turn verbatim so the provider sees a
            // well-formed call/result pairing on the next request. `content` is
            // moved, not cloned: on a long run the copies are the difference
            // between flat and sawtooth memory.
            history.push(Message::Assistant {
                id: None,
                content: OneOrMany::many(content)
                    .map_err(|e| MinionError::Llm(format!("empty assistant content: {e}")))?,
            });

            // Independent tool calls in the same turn have no ordering
            // relationship, so run them concurrently and keep the wall-clock
            // cost of a turn at the slowest tool rather than their sum.
            if let Some(trace) = trace {
                for call in &requested {
                    trace.tool_call(turn, &call.function.name, &call.function.arguments);
                }
            }

            let futures = requested.iter().map(|call| {
                let tools = Arc::clone(&self.tools);
                let name = call.function.name.clone();
                let arguments = call.function.arguments.clone();
                let budget = self.tool_budget(deadline);
                async move {
                    let started = Instant::now();
                    let result =
                        match tokio::time::timeout(budget, tools.invoke(&name, arguments.clone()))
                            .await
                        {
                            Ok(result) => result,
                            // A tool that never returns is the classic way an agent
                            // wedges. Time it out and hand the model the timeout as
                            // an ordinary tool failure: it can retry with a
                            // narrower request or route around the tool entirely.
                            Err(_) => Err(MinionError::Timeout {
                                operation: format!("tool `{name}`"),
                                seconds: budget.as_secs(),
                            }),
                        };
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
                let payload = truncate_result(payload, self.limits.max_tool_result_bytes);

                if let Some(trace) = trace {
                    trace.tool_result(turn, &name, ok, duration_ms as u64, &payload);
                }

                // Retain the most recent calls: when a run goes wrong, the tail
                // is the part that explains why.
                //
                // F12: `VecDeque::pop_front` rather than `Vec::remove(0)`,
                // which memmoved up to 100 records on every tool call past the
                // cap -- in the hot loop, for nothing.
                if progress.tool_calls.len() >= self.limits.max_transcript_calls {
                    progress.tool_calls.pop_front();
                    progress.dropped_tool_calls += 1;
                }
                // F11: the transcript keeps a *preview*, not a second copy.
                // The full payload lives in the history, which is where the
                // model reads it; the transcript is a diagnostic surface
                // returned in the response envelope. At the shipped limits the
                // duplicate cost up to 800 KB per run and went out on the wire
                // in every response.
                let preview = preview_of(&payload, TRANSCRIPT_PREVIEW_BYTES);
                progress.tool_calls.push_back(ToolCallRecord {
                    turn,
                    tool: name,
                    arguments,
                    result: preview,
                    result_bytes: payload.len(),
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

    /// Fail the run once its wall-clock budget is spent.
    fn check_deadline(&self, deadline: Option<Instant>, turn: usize) -> Result<()> {
        let Some(deadline) = deadline else {
            return Ok(());
        };
        if Instant::now() < deadline {
            return Ok(());
        }
        warn!(turn, "run deadline exceeded");
        Err(MinionError::Timeout {
            operation: "agent run".into(),
            seconds: self.run_timeout.unwrap_or_default().as_secs(),
        })
    }

    /// How long a tool may take: its own timeout, but never past the run's.
    ///
    /// Without the second clamp a 60-second tool started one second before the
    /// deadline would overshoot the run budget by a minute, which is how
    /// "bounded" runs quietly stop being bounded.
    fn tool_budget(&self, deadline: Option<Instant>) -> Duration {
        match deadline {
            Some(deadline) => self
                .tool_timeout
                .min(deadline.saturating_duration_since(Instant::now()))
                // Zero would make the call fail before it started; leave a
                // sliver so a fast tool can still finish.
                .max(Duration::from_millis(1)),
            None => self.tool_timeout,
        }
    }

    /// One completion, bounded by whatever is left of the run budget.
    async fn complete_within(
        &self,
        deadline: Option<Instant>,
        history: &[Message],
        definitions: &[ToolDefinition],
    ) -> Result<Vec<AssistantContent>> {
        let request = BrainRequest {
            preamble: &self.preamble,
            history,
            tools: definitions,
            temperature: self.temperature,
            max_tokens: self.max_tokens,
        };

        match deadline {
            // The brain has its own timeout; this one only ensures a slow
            // provider cannot outlive the run it belongs to.
            Some(deadline) => tokio::time::timeout_at(deadline, self.brain.complete(request))
                .await
                .unwrap_or_else(|_| {
                    Err(MinionError::Timeout {
                        operation: "agent run".into(),
                        seconds: self.run_timeout.unwrap_or_default().as_secs(),
                    })
                }),
            None => self.brain.complete(request).await,
        }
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
    async fn a_traced_run_publishes_every_step_it_took() {
        use crate::monitor::trace::EventKind;

        let brain = Arc::new(ScriptedBrain::new(
            "test-model",
            vec![
                call_turn("call-1", "echo", serde_json::json!({"secret": "hunter2"})),
                text_turn("all done"),
            ],
        ));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("echo")));

        let bus = crate::monitor::trace::TraceBus::new(100);
        // Stand in for an operator with the console open. F3 makes payloads
        // conditional on a live subscriber, so a test that asserts on payloads
        // has to be one.
        let _watching = bus.subscribe();
        let agent = loop_with(brain, registry, 5).with_trace(Arc::clone(&bus), "researcher");
        agent.run("do the thing").await.expect("run succeeds");

        let events = bus.replay(0);
        let kinds: Vec<EventKind> = events.iter().map(|event| event.kind).collect();
        assert_eq!(
            kinds,
            vec![
                EventKind::RunStart,
                EventKind::Turn,
                EventKind::LlmRequest,
                EventKind::LlmResponse,
                EventKind::ToolCall,
                EventKind::ToolResult,
                EventKind::Turn,
                EventKind::LlmRequest,
                EventKind::LlmResponse,
                EventKind::RunEnd,
            ],
            "the stream is the run, in order"
        );

        // Every event is attributable, or the console cannot separate two
        // workers running at once.
        let run_id = &events[0].run_id;
        assert!(!run_id.is_empty());
        assert!(events.iter().all(|event| &event.run_id == run_id));
        assert!(events.iter().all(|event| event.worker == "researcher"));

        let by_kind = |kind: EventKind| {
            events
                .iter()
                .find(|event| event.kind == kind)
                .unwrap_or_else(|| panic!("{kind:?} was published"))
        };

        // What went out, what came back, what the tool was asked, what it said.
        // Payloads exist because this test subscribed before running: F3 makes
        // detail conditional on someone actually watching.
        let request = by_kind(EventKind::LlmRequest);
        let detail = request.detail.as_deref().expect("request body");
        assert!(detail.contains("be useful"), "the preamble is shown");
        assert!(detail.contains("do the thing"), "the prompt is shown");

        let call = by_kind(EventKind::ToolCall);
        assert_eq!(call.tool.as_deref(), Some("echo"));
        assert_eq!(call.turn, Some(1));
        assert!(call.detail.as_deref().unwrap().contains("hunter2"));

        let result = by_kind(EventKind::ToolResult);
        assert_eq!(result.ok, Some(true));
        assert!(result.detail.as_deref().unwrap().contains("hunter2"));

        let end = by_kind(EventKind::RunEnd);
        assert_eq!(end.ok, Some(true));
        assert_eq!(end.turn, Some(2), "turns consumed");
        assert_eq!(end.detail.as_deref(), Some("all done"));
    }

    #[tokio::test]
    async fn a_failed_run_still_reports_how_far_it_got() {
        let brain = Arc::new(ScriptedBrain::new(
            "test-model",
            vec![
                call_turn("call-1", "echo", serde_json::json!({})),
                call_turn("call-2", "echo", serde_json::json!({})),
            ],
        ));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("echo")));

        let bus = crate::monitor::trace::TraceBus::new(100);
        let _watching = bus.subscribe();
        let agent = loop_with(brain, registry, 2).with_trace(Arc::clone(&bus), "researcher");
        agent
            .run("loop forever")
            .await
            .expect_err("the turn budget runs out");

        let end = bus
            .replay(0)
            .into_iter()
            .find(|event| event.kind == crate::monitor::trace::EventKind::RunEnd)
            .expect("the failure is published too");
        assert_eq!(end.ok, Some(false));
        assert_eq!(end.turn, Some(2), "both turns were spent");
        assert!(end.detail.as_deref().unwrap().contains("max turns"));
    }

    #[tokio::test]
    async fn a_traced_run_with_nobody_watching_skips_the_payloads() {
        // F3, measured at 15% of a run's CPU and 3.6 MB of RSS. The events
        // still describe the run; only the expensive bodies are skipped.
        let brain = Arc::new(ScriptedBrain::new(
            "test-model",
            vec![
                call_turn("call-1", "echo", serde_json::json!({"q": 1})),
                text_turn("done"),
            ],
        ));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("echo")));

        let bus = crate::monitor::trace::TraceBus::new(100);
        // Deliberately no subscriber.
        let agent = loop_with(brain, registry, 5).with_trace(Arc::clone(&bus), "researcher");
        agent.run("do the thing").await.expect("run succeeds");

        let events = bus.replay(0);
        assert!(!events.is_empty(), "the run is still traced");
        let request = events
            .iter()
            .find(|event| event.kind == crate::monitor::trace::EventKind::LlmRequest)
            .expect("the request event is still published");
        assert_eq!(
            request.detail, None,
            "the conversation must not be serialized for an empty audience"
        );
        assert!(
            request.summary.contains("test-model"),
            "the summary still says what happened: {}",
            request.summary
        );
    }

    #[tokio::test]
    async fn an_untraced_run_publishes_nothing() {
        let brain = Arc::new(ScriptedBrain::new("test-model", vec![text_turn("done")]));
        let bus = crate::monitor::trace::TraceBus::disabled();
        let agent = loop_with(brain, ToolRegistry::new(), 3).with_trace(Arc::clone(&bus), "worker");

        agent.run("hi").await.expect("run succeeds");

        assert!(bus.replay(0).is_empty());
    }

    /// A history shaped like a real run: prompt, then repeated
    /// assistant-tool-call / tool-result pairs.
    fn conversation(pairs: usize) -> Vec<Message> {
        let mut history = vec![Message::user("the original task")];
        for i in 0..pairs {
            history.push(Message::Assistant {
                id: None,
                content: OneOrMany::one(AssistantContent::tool_call(
                    format!("c{i}"),
                    "probe",
                    serde_json::json!({"i": i}),
                )),
            });
            history.push(Message::tool_result(format!("c{i}"), format!("result {i}")));
        }
        history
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

    // -----------------------------------------------------------------
    // Memory bounds
    // -----------------------------------------------------------------

    #[test]
    fn a_short_history_is_left_alone() {
        let mut history = conversation(2);
        let before = history.len();
        assert_eq!(compact_history(&mut history, 40), 0);
        assert_eq!(history.len(), before, "nothing to compact");
    }

    #[test]
    fn compaction_bounds_the_history_and_keeps_the_original_task() {
        // A model that forgets what it was asked will confidently finish the
        // wrong job, so the task message is the one that must survive.
        let mut history = conversation(30);
        assert_eq!(history.len(), 61);

        let dropped = compact_history(&mut history, 10);

        assert!(dropped > 0);
        assert!(history.len() <= 10, "got {}", history.len());
        match &history[0] {
            Message::User { content } => {
                let rendered = format!("{content:?}");
                assert!(rendered.contains("the original task"), "{rendered}");
            }
            other => panic!("the task must stay first, got {other:?}"),
        }
    }

    #[test]
    fn compaction_never_leaves_an_orphaned_tool_result() {
        // A tool result whose originating call was dropped is a 400 from the
        // provider on the very next turn.
        for max in 4..12 {
            let mut history = conversation(20);
            compact_history(&mut history, max);

            // Index 0 is the task and index 1 the elision notice; the window
            // proper starts at 2.
            assert!(
                !is_tool_result(&history[2]),
                "max={max} left an orphaned result at the window start"
            );
        }
    }

    #[test]
    fn a_window_too_small_for_a_pair_keeps_the_newest_exchange_intact() {
        // Rounding the budget down to nothing here would discard the results
        // the model just paid for, and it would loop re-fetching them.
        let mut history = conversation(20);
        compact_history(&mut history, 3);

        assert!(history.len() >= 4, "got {:?}", history.len());
        assert!(
            !is_tool_result(&history[2]),
            "the owning call must be present"
        );
        assert!(
            is_tool_result(history.last().unwrap()),
            "the newest result must survive"
        );
    }

    #[test]
    fn compaction_tells_the_model_that_turns_were_dropped() {
        let mut history = conversation(30);
        compact_history(&mut history, 8);
        let rendered = format!("{:?}", history[1]);
        assert!(rendered.contains("omitted"), "{rendered}");
    }

    #[test]
    fn a_huge_tool_result_is_truncated_with_an_explanation() {
        // Silent truncation has the model reason confidently from a fragment.
        let payload = "x".repeat(100_000);
        let truncated = truncate_result(payload, 1_000);

        assert!(truncated.len() < 1_200, "still {} bytes", truncated.len());
        assert!(truncated.contains("truncated"));
        assert!(truncated.contains("100000"), "must say what was withheld");
        assert!(truncated.contains("narrow the request"));
    }

    #[test]
    fn truncation_never_splits_a_utf8_character() {
        // The result goes straight into JSON; a split sequence is a panic or a
        // mangled payload downstream.
        let payload = "é".repeat(1_000);
        let truncated = truncate_result(payload, 101);
        assert!(truncated.is_char_boundary(101.min(truncated.len())));
        assert!(std::str::from_utf8(truncated.as_bytes()).is_ok());
    }

    #[test]
    fn a_result_at_the_limit_is_untouched() {
        let payload = "y".repeat(1_000);
        assert_eq!(truncate_result(payload.clone(), 1_000), payload);
    }

    #[tokio::test]
    async fn tool_results_are_capped_before_reaching_the_history() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::big("firehose", 50_000)));

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                call_turn("c1", "firehose", serde_json::json!({})),
                text_turn("done"),
            ],
        ));
        let agent = loop_with(brain.clone(), registry, 5).with_limits(RunLimits {
            max_history_messages: 40,
            max_tool_result_bytes: 500,
            max_transcript_calls: 100,
        });

        let run = agent.run("go").await.expect("succeeds");

        assert!(
            run.tool_calls[0].result.len() < 700,
            "transcript kept {} bytes",
            run.tool_calls[0].result.len()
        );
        // And the model must not have been sent the full firehose either.
        let histories = brain.seen_histories.lock().unwrap();
        let rendered = format!("{:?}", histories[1]);
        assert!(
            rendered.len() < 5_000,
            "history grew to {} bytes",
            rendered.len()
        );
    }

    #[tokio::test]
    async fn the_transcript_is_capped_and_reports_what_it_dropped() {
        // A 200-turn run must not accumulate 200 records of tool output; a
        // truncated transcript that claims to be complete is worse than a
        // short one that says so.
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("spin")));

        let mut script: Vec<Result<Vec<AssistantContent>>> = (0..10)
            .map(|i| call_turn(&format!("c{i}"), "spin", serde_json::json!({"i": i})))
            .collect();
        script.push(text_turn("finished"));

        let brain = Arc::new(ScriptedBrain::new("m", script));
        let agent = loop_with(brain, registry, 20).with_limits(RunLimits {
            max_history_messages: 100,
            max_tool_result_bytes: 8192,
            max_transcript_calls: 3,
        });

        let run = agent.run("spin").await.expect("succeeds");

        assert_eq!(run.tool_calls.len(), 3, "retention cap holds");
        assert_eq!(run.dropped_tool_calls, 7);
        // The retained ones are the most recent -- the tail explains failures.
        assert_eq!(run.tool_calls[2].arguments["i"], 9);
    }

    #[tokio::test]
    async fn a_long_run_compacts_its_history_and_says_so() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::new("probe")));

        let mut script: Vec<Result<Vec<AssistantContent>>> = (0..12)
            .map(|i| call_turn(&format!("c{i}"), "probe", serde_json::json!({})))
            .collect();
        script.push(text_turn("done"));

        let brain = Arc::new(ScriptedBrain::new("m", script));
        let agent = loop_with(brain.clone(), registry, 20).with_limits(RunLimits {
            max_history_messages: 6,
            max_tool_result_bytes: 8192,
            max_transcript_calls: 100,
        });

        let run = agent.run("go").await.expect("succeeds");
        assert!(run.compacted_messages > 0, "expected compaction to kick in");

        // Every request the provider saw stayed within the bound.
        let histories = brain.seen_histories.lock().unwrap();
        for (turn, history) in histories.iter().enumerate() {
            assert!(
                history.len() <= 6,
                "turn {turn} sent {} messages",
                history.len()
            );
        }
    }

    // -----------------------------------------------------------------
    // Timeouts and deadlines
    // -----------------------------------------------------------------

    #[tokio::test(start_paused = true)]
    async fn a_hanging_tool_is_timed_out_and_reported_to_the_model() {
        // The classic wedge: one tool never returns and the agent is gone for
        // good. The model should get a timeout it can route around.
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::hanging("stuck")));

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                call_turn("c1", "stuck", serde_json::json!({})),
                text_turn("worked around it"),
            ],
        ));
        let agent = loop_with(brain, registry, 5).with_tool_timeout(Duration::from_secs(10));

        let run = agent.run("go").await.expect("the run must survive");

        assert_eq!(run.output, "worked around it");
        assert!(!run.tool_calls[0].ok);
        assert!(
            run.tool_calls[0].result.contains("timed out"),
            "got {}",
            run.tool_calls[0].result
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_run_deadline_ends_a_runaway_agent() {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::slow("plod", Duration::from_secs(30))));

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            (0..100)
                .map(|i| call_turn(&format!("c{i}"), "plod", serde_json::json!({})))
                .collect(),
        ));
        let agent = loop_with(brain, registry, 1_000)
            .with_tool_timeout(Duration::from_secs(60))
            .with_run_timeout(Some(Duration::from_secs(90)));

        let err = agent.run("forever").await.expect_err("must be cut off");

        assert!(
            matches!(err, MinionError::Timeout { .. }),
            "expected a timeout, got {err}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_tool_may_not_overrun_the_run_deadline() {
        // A 60s tool starting one second before the deadline would otherwise
        // overshoot the run budget by a minute.
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(EchoTool::hanging("stuck")));

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            vec![
                call_turn("c1", "stuck", serde_json::json!({})),
                text_turn("done"),
            ],
        ));
        let agent = loop_with(brain, registry, 5)
            .with_tool_timeout(Duration::from_secs(600))
            .with_run_timeout(Some(Duration::from_secs(20)));

        let started = Instant::now();
        let result = agent.run("go").await;
        let elapsed = started.elapsed();

        assert!(result.is_err(), "the run budget must win");
        assert!(
            elapsed < Duration::from_secs(60),
            "the tool ran {elapsed:?}, past the run deadline"
        );
    }

    #[tokio::test]
    async fn no_run_timeout_means_no_deadline() {
        let brain = Arc::new(ScriptedBrain::always_text("m", "ok"));
        let agent = loop_with(brain, ToolRegistry::new(), 5).with_run_timeout(None);
        assert!(agent.run("go").await.is_ok());
    }

    // -----------------------------------------------------------------
    // Operator control
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn a_stopped_run_ends_at_the_next_turn_boundary() {
        let tool = Arc::new(EchoTool::new("spin"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            (0..50)
                .map(|i| call_turn(&format!("c{i}"), "spin", serde_json::json!({})))
                .collect(),
        ));
        let agent = loop_with(brain.clone(), registry, 50);

        let control = Arc::new(RunControl::new());
        control.stop("operator pressed stop");

        let err = agent
            .run_controlled("go", control)
            .await
            .expect_err("must stop");

        assert!(matches!(err, MinionError::Cancelled(_)));
        assert!(err.to_string().contains("operator pressed stop"));
        assert_eq!(brain.call_count(), 0, "stopped before spending a turn");
    }

    /// Stops the run from inside a tool call, standing in for a control command
    /// that arrives while the agent is mid-turn.
    struct StopFromToolTool(Arc<RunControl>);

    #[async_trait::async_trait]
    impl crate::tools::registry::DynTool for StopFromToolTool {
        fn name(&self) -> &str {
            "trip"
        }
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "trip".into(),
                description: "stops the run".into(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
            }
        }
        async fn invoke(&self, _: serde_json::Value) -> Result<String> {
            self.0.stop("changed my mind");
            Ok("stopped".into())
        }
    }

    #[tokio::test]
    async fn a_stop_arriving_mid_run_takes_effect_at_the_next_boundary() {
        // The run is well underway -- one turn spent, tools executed -- when the
        // stop lands. It must not silently finish its 50-turn budget.
        let control = Arc::new(RunControl::new());
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(StopFromToolTool(Arc::clone(&control))));

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            (0..50)
                .map(|i| call_turn(&format!("c{i}"), "trip", serde_json::json!({})))
                .collect(),
        ));
        let agent = loop_with(brain.clone(), registry, 50);

        let err = agent
            .run_controlled("go", Arc::clone(&control))
            .await
            .expect_err("must stop");

        assert!(matches!(err, MinionError::Cancelled(_)), "{err}");
        assert!(err.to_string().contains("changed my mind"));
        assert_eq!(
            brain.call_count(),
            1,
            "the stop landed during turn 1 and turn 2 never started"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_paused_run_makes_no_further_provider_calls_until_resumed() {
        let tool = Arc::new(EchoTool::new("spin"));
        let mut registry = ToolRegistry::new();
        registry.register_dyn(tool.clone());

        let brain = Arc::new(ScriptedBrain::new(
            "m",
            (0..20)
                .map(|i| call_turn(&format!("c{i}"), "spin", serde_json::json!({})))
                .collect(),
        ));
        let agent = loop_with(brain.clone(), registry, 20);
        let control = Arc::new(RunControl::new());
        control.pause();

        let handle = tokio::spawn({
            let agent = agent.clone();
            let control = Arc::clone(&control);
            async move { agent.run_controlled("go", control).await }
        });

        tokio::time::advance(Duration::from_secs(300)).await;
        tokio::task::yield_now().await;

        assert_eq!(
            brain.call_count(),
            0,
            "a paused run must not keep spending tokens"
        );
        assert!(!handle.is_finished(), "the run is held, not finished");

        control.stop("done testing");
        let _ = handle.await;
    }

    #[tokio::test]
    async fn an_uncontrolled_run_behaves_exactly_as_before() {
        let brain = Arc::new(ScriptedBrain::always_text("m", "ok"));
        let agent = loop_with(brain, ToolRegistry::new(), 5);
        let run = agent.run("go").await.expect("succeeds");
        assert_eq!(run.output, "ok");
        assert_eq!(run.dropped_tool_calls, 0);
        assert_eq!(run.compacted_messages, 0);
    }

    #[test]
    fn an_outcome_can_name_the_agent_that_produced_it() {
        // With several workers per container and several containers per topic,
        // an unattributable result cannot be debugged.
        let outcome =
            RunOutcome::from_result(Err(MinionError::Llm("boom".into())), Some("corr-1".into()))
                .from_agent("minion-abc123", "researcher");

        let json = serde_json::to_value(&outcome).expect("serializes");
        assert_eq!(json["agent_id"], "minion-abc123");
        assert_eq!(json["worker"], "researcher");
    }

    #[test]
    fn timeouts_and_open_breakers_are_flagged_as_retryable() {
        // Transport-level retry policy reads this rather than parsing prose.
        let timed_out = RunOutcome::from_result(
            Err(MinionError::Timeout {
                operation: "agent run".into(),
                seconds: 900,
            }),
            None,
        );
        assert!(timed_out.is_retryable());

        let denied = RunOutcome::from_result(Err(MinionError::Llm("401 denied".into())), None);
        assert!(!denied.is_retryable());

        let fine = RunOutcome::from_result(
            Ok(AgentRun {
                output: "ok".into(),
                turns: 1,
                tool_calls: vec![],
                model: "m".into(),
                duration_ms: 1,
                dropped_tool_calls: 0,
                compacted_messages: 0,
                invoked_skills: vec![],
            }),
            None,
        );
        assert!(!fine.is_retryable());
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
