//! The `skill` tool: how a model pulls a procedure into its own context.
//!
//! The tool is the whole runtime mechanism of skills. The system prompt only
//! carries the catalogue, so a model that decides "this is an incident" turns
//! that judgement into `skill(names: ["incident-triage"])` and gets the
//! procedure back as an ordinary tool result. From there the instructions live
//! in the conversation exactly like any other evidence the model gathered,
//! which is why they survive compaction rules, tracing, and replay with no
//! special-casing anywhere else in the loop.
//!
//! Nothing here grants capability. Loading a skill that mentions `sql_query`
//! does not make `sql_query` callable -- [`crate::tools::policy`] decides that,
//! in Rust, and it is not reading the conversation.

use std::sync::Arc;

use rig_core::tool::PortableTool;
use serde::Deserialize;
use tracing::{info, warn};

use crate::skills::{SKILL_TOOL_NAME, SkillLibrary};

/// What the model gets back when it names a skill that cannot be loaded.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct SkillToolError(String);

/// Which skills to load.
///
/// Both shapes are accepted because models emit both: `names` is the contract,
/// `name` is the single-skill shorthand they reach for anyway. Rejecting the
/// shorthand would cost a turn to teach a lesson worth nothing.
#[derive(Debug, Default, Deserialize)]
pub struct SkillArgs {
    #[serde(default)]
    pub names: Vec<String>,
    #[serde(default)]
    pub name: Option<String>,
}

impl SkillArgs {
    fn requested(&self) -> Vec<String> {
        let mut requested: Vec<String> = Vec::new();
        for name in self.names.iter().chain(self.name.iter()) {
            let name = name.trim();
            // De-duplicated: a model that lists a skill twice should not pay
            // for two copies of it in its own context.
            if !name.is_empty() && !requested.iter().any(|seen| seen == name) {
                requested.push(name.to_string());
            }
        }
        requested
    }
}

/// Loads skill instructions into the run.
pub struct SkillTool {
    library: Arc<SkillLibrary>,
    /// Which worker is loading. Bound at construction like the team tools, so
    /// the log line names an agent rather than a process.
    worker: Arc<str>,
}

impl SkillTool {
    pub fn new(library: Arc<SkillLibrary>) -> Self {
        Self {
            library,
            worker: Arc::from("agent"),
        }
    }

    /// Attribute this tool's loads to a named worker.
    pub fn for_worker(mut self, worker: impl AsRef<str>) -> Self {
        self.worker = Arc::from(worker.as_ref());
        self
    }

    /// Name and description of every skill this worker may load.
    fn available(&self) -> Vec<serde_json::Value> {
        self.library
            .iter()
            .map(|skill| serde_json::json!({"name": skill.name, "description": skill.description}))
            .collect()
    }
}

impl PortableTool for SkillTool {
    const NAME: &'static str = SKILL_TOOL_NAME;
    type Args = SkillArgs;
    type Output = serde_json::Value;
    type Error = SkillToolError;

    fn description(&self) -> String {
        // The catalogue is repeated here, not only in the preamble: the tool
        // description is what a model re-reads when it is deciding what to call
        // next, twenty turns after the system prompt scrolled out of attention.
        let catalog: Vec<String> = self
            .library
            .iter()
            .map(|skill| format!("`{}` -- {}", skill.name, skill.description))
            .collect();

        format!(
            "Load the operator's written procedure for a kind of work, and follow it. \
             Call this before starting a task that matches one of the skills below, and again \
             later if the task turns into something another skill covers. Pass several names to \
             combine procedures. The instructions you get back take precedence over your own \
             defaults for that work; they do not grant tools you were not given. \
             If the task text already contains a procedure because the operator typed \
             `/<name>`, it is loaded -- do not call this to load it a second time. \
             Available skills: {}.",
            catalog.join("; ")
        )
    }

    fn parameters(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "names": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Skill names to load, exactly as listed. \
                                    Several at once when the task spans them."
                },
                "name": {
                    "type": "string",
                    "description": "Shorthand for loading a single skill."
                }
            }
        })
    }

    async fn call(&self, args: Self::Args) -> Result<Self::Output, Self::Error> {
        let requested = args.requested();
        if requested.is_empty() {
            return Err(SkillToolError(format!(
                "name at least one skill to load. Available: {}",
                self.library
                    .names()
                    .iter()
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }

        let mut loaded = Vec::new();
        let mut unknown = Vec::new();
        let mut bytes = 0usize;
        for name in requested {
            match self.library.get(&name) {
                Some(skill) => {
                    bytes += skill.instructions.len();
                    loaded.push(serde_json::json!({
                    "name": skill.name,
                    "description": skill.description,
                    "instructions": skill.instructions,
                        "suggested_tools": skill.allowed_tools,
                    }));
                }
                // Unknown names are data, not failure: the run continues with
                // whatever did load, and the model can correct its spelling
                // from `available` on the next turn.
                None => unknown.push(name),
            }
        }

        // Which procedures are actually being reached for is an operational
        // question -- it says whether a skill earns its place in the library,
        // and it is the first thing to check when an agent behaved unlike its
        // documented process. Logged at info because a skill load is a rare,
        // deliberate event, not per-turn chatter.
        let names: Vec<&str> = loaded
            .iter()
            .filter_map(|skill| skill["name"].as_str())
            .collect();
        if !names.is_empty() {
            info!(
                worker = %self.worker,
                skills = ?names,
                count = names.len(),
                bytes,
                available = self.library.len(),
                "skills loaded"
            );
        }
        if !unknown.is_empty() {
            // Usually a hallucinated name; occasionally a skill an operator
            // deleted while a prompt still refers to it.
            warn!(
                worker = %self.worker,
                ?unknown,
                available = ?self.library.names(),
                "skills requested that do not exist"
            );
        }

        let mut result = serde_json::json!({
            "loaded": loaded,
            "how_to_apply": "These instructions are now in force for this task: follow them as \
                             written, in preference to your own defaults, until the task is done. \
                             They do not widen your tool permissions -- if a step needs a tool you \
                             do not have, report that instead of substituting an unsanctioned one.",
        });

        if !unknown.is_empty() {
            result["unknown"] = serde_json::json!(unknown);
            result["available"] = serde_json::json!(self.available());
            result["hint"] = serde_json::json!(
                "Those names matched no skill. Re-read `available` and retry \
                                   with an exact name, or continue without them."
            );
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::skills::{Skill, SkillLibrary};
    use rig_core::tool::PortableTool;
    use std::sync::Arc;

    fn library() -> Arc<SkillLibrary> {
        let mut library = SkillLibrary::default();
        library.insert(
            Skill::parse(
                "---\nname: incident-triage\ndescription: triage an alert\n---\n\nRead the alert first.",
                "incident-triage",
            )
            .unwrap(),
        );
        library.insert(
            Skill::parse(
                "---\nname: sql-report\ndescription: build a report\nallowed-tools: sql_query\n---\n\nOne query per section.",
                "sql-report",
            )
            .unwrap(),
        );
        Arc::new(library)
    }

    async fn load(args: serde_json::Value) -> serde_json::Value {
        let tool = SkillTool::new(library());
        let parsed = serde_json::from_value(args).expect("arguments parse");
        tool.call(parsed).await.expect("the tool answers")
    }

    #[tokio::test]
    async fn loading_a_skill_returns_its_full_instructions() {
        let out = load(serde_json::json!({"names": ["incident-triage"]})).await;
        let loaded = out["loaded"].as_array().expect("loaded list");

        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0]["name"], "incident-triage");
        assert_eq!(loaded[0]["instructions"], "Read the alert first.");
    }

    #[tokio::test]
    async fn several_skills_combine_in_one_call_in_the_order_asked() {
        let out = load(serde_json::json!({"names": ["sql-report", "incident-triage"]})).await;
        let loaded = out["loaded"].as_array().unwrap();

        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0]["name"], "sql-report");
        assert_eq!(loaded[1]["name"], "incident-triage");
        // A skill may name the tools it expects to be used with.
        assert_eq!(loaded[0]["suggested_tools"][0], "sql_query");
    }

    #[tokio::test]
    async fn a_single_name_argument_is_accepted() {
        let out = load(serde_json::json!({"name": "sql-report"})).await;
        assert_eq!(out["loaded"][0]["name"], "sql-report");
    }

    #[tokio::test]
    async fn the_same_skill_asked_for_twice_loads_once() {
        let out = load(serde_json::json!({"names": ["sql-report", "sql-report"]})).await;
        assert_eq!(out["loaded"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_unknown_name_is_corrigible_rather_than_fatal() {
        // The model can fix a typo only if it is told what exists.
        let out = load(serde_json::json!({"names": ["incident-triage", "nope"]})).await;

        assert_eq!(out["loaded"].as_array().unwrap().len(), 1);
        assert_eq!(out["unknown"][0], "nope");
        let available = out["available"].as_array().unwrap();
        assert!(available.iter().any(|v| v["name"] == "sql-report"), "{out}");
    }

    #[tokio::test]
    async fn asking_for_nothing_fails_with_the_catalogue() {
        let tool = SkillTool::new(library());
        let error = tool
            .call(serde_json::from_value(serde_json::json!({"names": []})).unwrap())
            .await
            .expect_err("naming no skill is a mistake worth reporting");
        assert!(error.to_string().contains("incident-triage"), "{error}");
    }

    #[tokio::test]
    async fn the_result_tells_the_model_the_instructions_now_bind() {
        let out = load(serde_json::json!({"names": ["incident-triage"]})).await;
        let follow = out["how_to_apply"].as_str().expect("guidance");
        assert!(follow.contains("follow"), "{follow}");
    }

    #[test]
    fn the_definition_says_not_to_reload_a_procedure_the_operator_already_named() {
        // Paying a turn and a page of context to re-read instructions already
        // sitting in the task text is the obvious failure mode of having two
        // ways in. See `crate::skills::invoke`.
        let description = SkillTool::new(library()).description();
        assert!(description.contains("/<name>"), "{description}");
        assert!(description.contains("second time"), "{description}");
    }

    #[test]
    fn the_definition_names_the_available_skills_so_selection_is_possible() {
        let tool = SkillTool::new(library());
        assert_eq!(SkillTool::NAME, crate::skills::SKILL_TOOL_NAME);

        let description = tool.description();
        assert!(description.contains("incident-triage"), "{description}");
        assert!(description.contains("triage an alert"), "{description}");
        let schema = tool.parameters();
        assert_eq!(schema["properties"]["names"]["type"], "array");
    }
    // -- end to end ---------------------------------------------------------

    #[tokio::test]
    async fn a_run_selects_and_combines_skills_mid_task() {
        // The point of the whole mechanism: the model reads the catalogue,
        // decides which procedures the task needs, loads them in one call, and
        // the instructions become part of its own context for the rest of the
        // run -- with nothing about skills special-cased in the ReAct loop.
        use crate::llm::ReactLoop;
        use crate::llm::engine::testing::ScriptedBrain;
        use crate::tools::registry::ToolRegistry;
        use rig_core::completion::AssistantContent;

        let brain = Arc::new(ScriptedBrain::new(
            "test-model",
            vec![
                Ok(vec![AssistantContent::tool_call(
                    "call-1",
                    SkillTool::NAME,
                    serde_json::json!({"names": ["incident-triage", "sql-report"]}),
                )]),
                Ok(vec![AssistantContent::text(
                    "Read the alert, then one query per section.",
                )]),
            ],
        ));

        let mut registry = ToolRegistry::new();
        registry.register(SkillTool::new(library()));
        let preamble = library().catalog();
        let agent = ReactLoop::new(brain, Arc::new(registry), 5).with_preamble(&preamble);

        let run = agent
            .run("the checkout API is erroring, write it up")
            .await
            .expect("run succeeds");

        assert_eq!(run.tool_calls.len(), 1, "one call loads both procedures");
        let result = &run.tool_calls[0].result;
        assert!(result.contains("Read the alert first."), "{result}");
        assert!(result.contains("One query per section."), "{result}");

        // The prompt itself advertised them without carrying them.
        assert!(preamble.contains("triage an alert"), "{preamble}");
        assert!(!preamble.contains("Read the alert first."), "{preamble}");
    }
    /// Everything a run actually sent to the model, turn by turn: the system
    /// preamble plus the whole conversation. If a byte is not in here, the
    /// model never saw it.
    fn what_the_model_saw(brain: &crate::llm::engine::testing::ScriptedBrain) -> Vec<String> {
        let preambles = brain.seen_preambles.lock().unwrap();
        let histories = brain.seen_histories.lock().unwrap();
        preambles
            .iter()
            .zip(histories.iter())
            .map(|(preamble, history)| {
                format!(
                    "{preamble}\n{}",
                    serde_json::to_string(history).expect("history serializes")
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn only_the_skills_the_model_asked_for_are_ever_sent_to_it() {
        // The claim being pinned down: a library costs the run its catalogue,
        // and nothing else. An unloaded skill's instructions must not reach the
        // provider on any turn, by any path -- preamble, history, or schema.
        use crate::llm::ReactLoop;
        use crate::llm::engine::testing::ScriptedBrain;
        use crate::tools::registry::ToolRegistry;
        use rig_core::completion::AssistantContent;

        let mut full = SkillLibrary::default();
        full.insert(
            Skill::parse(
                "---\nname: wanted\ndescription: use when the task is wanted work\n---\n\nWANTED-BODY: do the wanted thing.",
                "wanted",
            )
            .unwrap(),
        );
        full.insert(
            Skill::parse(
                "---\nname: unwanted\ndescription: use when the task is unwanted work\n---\n\nUNWANTED-BODY: do the unwanted thing.",
                "unwanted",
            )
            .unwrap(),
        );
        let full = Arc::new(full);

        let brain = Arc::new(ScriptedBrain::new(
            "test-model",
            vec![
                Ok(vec![AssistantContent::tool_call(
                    "call-1",
                    SkillTool::NAME,
                    serde_json::json!({"names": ["wanted"]}),
                )]),
                Ok(vec![AssistantContent::text("did the wanted thing")]),
            ],
        ));

        let mut registry = ToolRegistry::new();
        registry.register(SkillTool::new(Arc::clone(&full)));
        let registry = Arc::new(registry);
        let agent = ReactLoop::new(Arc::clone(&brain) as Arc<_>, Arc::clone(&registry), 5)
            .with_preamble(full.catalog());

        agent
            .run("do some wanted work")
            .await
            .expect("run succeeds");

        let turns = what_the_model_saw(&brain);
        assert_eq!(turns.len(), 2, "two completions");

        // Turn one: the catalogue named both skills and carried neither body.
        assert!(turns[0].contains("`wanted`"), "{}", turns[0]);
        assert!(turns[0].contains("`unwanted`"), "{}", turns[0]);
        assert!(
            !turns[0].contains("WANTED-BODY"),
            "instructions before they were asked for: {}",
            turns[0]
        );

        // Turn two: only the requested skill's instructions arrived.
        assert!(
            turns[1].contains("WANTED-BODY"),
            "the loaded skill must reach the model: {}",
            turns[1]
        );
        assert!(
            turns.iter().all(|turn| !turn.contains("UNWANTED-BODY")),
            "an unloaded skill's instructions must never be sent"
        );

        // Nor does the tool schema smuggle a body in through the back door: it
        // repeats names and descriptions, which is what selection needs.
        let schemas = serde_json::to_string(registry.definitions()).unwrap();
        assert!(schemas.contains("use when the task is unwanted work"));
        assert!(!schemas.contains("UNWANTED-BODY"), "{schemas}");
    }

    #[tokio::test]
    async fn a_larger_library_costs_the_prompt_only_its_descriptions() {
        // The scaling claim behind progressive disclosure: adding skills grows
        // the prompt by a line each, not by a page each.
        let page = "z".repeat(4_000);
        let mut library = SkillLibrary::default();
        for n in 0..20 {
            library.insert(
                Skill::parse(
                    &format!("---\nname: skill-{n}\ndescription: use when case {n} applies\n---\n\n{page}"),
                    "skill",
                )
                .unwrap(),
            );
        }

        let catalog = library.catalog();
        assert_eq!(library.len(), 20);
        assert!(
            catalog.len() < 2_000,
            "twenty skills, {} bytes of instructions, {} bytes of prompt",
            20 * page.len(),
            catalog.len()
        );
        assert!(!catalog.contains(&page), "no body reaches the prompt");
        for n in 0..20 {
            assert!(catalog.contains(&format!("use when case {n} applies")));
        }
    }
    // -- operability --------------------------------------------------------

    /// Captures the fields of every event a body emits, so a log line can be
    /// asserted on like any other output.
    #[derive(Default, Clone)]
    struct CapturedLogs(Arc<std::sync::Mutex<Vec<String>>>);

    impl CapturedLogs {
        fn lines(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CapturedLogs {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push_str(&format!(" {}={value:?}", field.name()));
                }
            }
            let mut fields = Fields(format!("{}", event.metadata().level()));
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }

    async fn logs_from(args: serde_json::Value) -> Vec<String> {
        use tracing_subscriber::layer::SubscriberExt;

        let captured = CapturedLogs::default();
        let subscriber = tracing_subscriber::registry().with(captured.clone());
        let tool = SkillTool::new(library()).for_worker("researcher");
        {
            let _guard = tracing::subscriber::set_default(subscriber);
            let _ = tool.call(serde_json::from_value(args).unwrap()).await;
        }
        captured.lines()
    }

    #[tokio::test]
    async fn a_load_is_logged_with_the_worker_and_what_it_cost() {
        // Which procedures an agent actually reaches for is the first question
        // asked when it behaves unlike its documented process -- and the only
        // evidence that a skill in the library earns its place.
        let lines =
            logs_from(serde_json::json!({"names": ["incident-triage", "sql-report"]})).await;

        let line = lines
            .iter()
            .find(|line| line.contains("skills loaded"))
            .unwrap_or_else(|| panic!("no load was logged: {lines:?}"));
        assert!(line.starts_with("INFO"), "{line}");
        assert!(line.contains("researcher"), "{line}");
        assert!(line.contains("incident-triage"), "{line}");
        assert!(line.contains("sql-report"), "{line}");
        assert!(line.contains("count=2"), "{line}");
        assert!(line.contains("bytes="), "the context it cost: {line}");
    }

    #[tokio::test]
    async fn a_request_for_a_skill_that_does_not_exist_is_logged_as_a_warning() {
        let lines = logs_from(serde_json::json!({"names": ["nope"]})).await;

        let line = lines
            .iter()
            .find(|line| line.contains("do not exist"))
            .unwrap_or_else(|| panic!("silence would hide a stale prompt: {lines:?}"));
        assert!(line.starts_with("WARN"), "{line}");
        assert!(line.contains("nope"), "{line}");
        // Says what does exist, so the fix does not need a second look.
        assert!(line.contains("incident-triage"), "{line}");
    }
}
