//! Slash invocation: the operator naming the procedure instead of describing it.
//!
//! [`super::tool::SkillTool`] covers the case where the *model* decides which
//! procedure a task needs. This module covers the other case: an operator who
//! already knows, and says so the way they would in the Claude Code CLI --
//!
//! ```text
//! /incident-triage checkout is returning 500s since the 14:20 deploy
//! ```
//!
//! The difference is who chooses, and it matters more than it looks. Left to
//! the catalogue, a skill is a suggestion: the model reads a one-line
//! description, judges relevance, and may reasonably decide the task does not
//! need it -- which is right for exploratory work and wrong for a page at 3am,
//! where the operator wants *this* runbook followed and wants to know it was.
//! A slash command removes the judgement: the named procedure is resolved here,
//! in Rust, before the first completion, and its instructions are in the very
//! first message the model sees.
//!
//! That also buys a turn. Selection through the tool costs a completion to
//! decide, a tool round-trip to load, and a second completion to begin -- per
//! run, on every task whose procedure was never in doubt.
//!
//! ## What counts as a command
//!
//! Prompts are prose written by people, and they are full of slashes that are
//! not commands: `/var/log/app.log`, `https://host/data-report`, `and/or`,
//! `` `/incident-triage` `` written as a question about the command. So a token
//! is a command only when
//!
//! * the `/` starts the prompt or follows whitespace,
//! * the word after it is a skill slug (`[a-z0-9][a-z0-9_-]*`, case-folded),
//! * what follows the word is whitespace, the end, or sentence punctuation --
//!   never `/` or a file extension.
//!
//! An unresolvable word is only *reported* when it leads the prompt, which is
//! the one position where a command is unambiguous. Mid-sentence, `/health` is
//! far likelier to be an endpoint than a typo, and complaining would be noise.
//!
//! ## Precedence is unchanged
//!
//! An invoked skill binds exactly as hard as a loaded one, and grants exactly
//! as much: nothing. Tool policy, the filesystem sandbox and the turn budget
//! are enforced outside the conversation, so typing `/incident-triage` cannot
//! hand a worker a tool its policy denies.

use crate::skills::SkillLibrary;

/// Stands in for a placeholder the invocation had no value for. Better than an
/// empty string, which silently turns "Greet $1." into a sentence about no one.
const NONE_GIVEN: &str = "(none given)";

/// Punctuation allowed to sit directly after a command word.
const TRAILING_PUNCTUATION: [char; 10] = [',', ';', ':', '!', '?', ')', ']', '"', '\'', '.'];

/// One `/name` found in a prompt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    /// The skill it resolved to.
    pub name: String,
    /// Everything after the command word, when the command led the prompt.
    /// Inline mentions carry no arguments -- the sentence around them is the
    /// task already.
    pub args: String,
    /// Whether it led the prompt, i.e. was typed as a command rather than
    /// mentioned in passing.
    pub leading: bool,
}

/// The result of resolving a prompt's commands.
///
/// `prompt` is what the run actually sends. When nothing resolved it is the
/// operator's text, byte for byte: a prompt with no commands in it must not be
/// rewritten by a feature it never used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expansion {
    pub prompt: String,
    /// Skills inlined, in the order they were typed, without repeats.
    pub invoked: Vec<String>,
    /// Leading commands that matched no skill. Not an error: the run continues
    /// and the model is told what does exist.
    pub unknown: Vec<String>,
}

impl Expansion {
    /// Whether the prompt went through untouched.
    pub fn is_empty(&self) -> bool {
        self.invoked.is_empty() && self.unknown.is_empty()
    }

    fn unchanged(prompt: &str) -> Self {
        Self {
            prompt: prompt.to_string(),
            invoked: Vec::new(),
            unknown: Vec::new(),
        }
    }
}

/// Resolve every command in `prompt` against `library`.
pub fn expand(library: &SkillLibrary, prompt: &str) -> Expansion {
    if library.is_empty() || !prompt.contains('/') {
        return Expansion::unchanged(prompt);
    }

    let commands = scan(prompt);
    if commands.is_empty() {
        return Expansion::unchanged(prompt);
    }

    // The leading command, if any, is the one that owns the rest of the line as
    // its arguments -- and the only one whose word is consumed, because
    // "/incident-triage prod is down" is a command with a task, whereas "use
    // /data-report on this csv" is a sentence that happens to name one.
    let leading = commands.first().filter(|command| command.leading);
    let mut task = prompt.trim().to_string();
    let mut unknown = Vec::new();

    if let Some(command) = leading {
        match library.get(&command.word.to_ascii_lowercase()) {
            Some(_) => {
                task = command.rest.trim().to_string();
            }
            None => unknown.push(command.word.to_ascii_lowercase()),
        }
    }

    let mut invoked: Vec<Invocation> = Vec::new();
    for command in &commands {
        let name = command.word.to_ascii_lowercase();
        if library.get(&name).is_none() || invoked.iter().any(|seen| seen.name == name) {
            continue;
        }
        invoked.push(Invocation {
            name,
            args: if command.leading {
                command.rest.trim().to_string()
            } else {
                String::new()
            },
            leading: command.leading,
        });
    }

    if invoked.is_empty() && unknown.is_empty() {
        return Expansion::unchanged(prompt);
    }

    Expansion {
        prompt: render(library, &invoked, &unknown, &task),
        invoked: invoked.into_iter().map(|entry| entry.name).collect(),
        unknown,
    }
}

// ---------------------------------------------------------------------------
// Scanning
// ---------------------------------------------------------------------------

/// A `/word` that passed the "this is a command, not prose" test.
#[derive(Debug)]
struct Command<'a> {
    word: &'a str,
    /// Text after the word, kept for the leading command's arguments.
    rest: &'a str,
    leading: bool,
}

fn scan(prompt: &str) -> Vec<Command<'_>> {
    let first_word_start = prompt.len() - prompt.trim_start().len();
    let mut commands = Vec::new();

    for (index, _) in prompt.match_indices('/') {
        // A command's slash starts the prompt or follows whitespace. This one
        // rule is what excludes `and/or`, `http://host/x`, `/usr/bin/thing`
        // after its first segment, and a command quoted in backticks.
        let preceded_ok = prompt[..index]
            .chars()
            .next_back()
            .is_none_or(char::is_whitespace);
        if !preceded_ok {
            continue;
        }

        let after = &prompt[index + 1..];
        let word_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '-' || c == '_'))
            .unwrap_or(after.len());
        let word = &after[..word_len];
        if word.is_empty() || !word.starts_with(|c: char| c.is_ascii_alphanumeric()) {
            continue;
        }

        let rest = &after[word_len..];
        if !terminates_a_command(rest) {
            continue;
        }

        commands.push(Command {
            word,
            rest,
            leading: index == first_word_start,
        });
    }

    commands
}

/// Whether what follows a command word is consistent with it being a command.
///
/// `/var/log` continues with a slash, `/incident-triage.md` with a file
/// extension; both are paths. A comma, a full stop at the end of a sentence, or
/// nothing at all are all ordinary ways to finish typing a command.
fn terminates_a_command(rest: &str) -> bool {
    let mut chars = rest.chars();
    match chars.next() {
        None => true,
        Some(c) if c.is_whitespace() => true,
        Some('.') => chars.next().is_none_or(char::is_whitespace),
        Some(c) if TRAILING_PUNCTUATION.contains(&c) => true,
        Some(_) => false,
    }
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

/// Build the prompt the model actually receives: the procedures first, because
/// they govern the work, then the task, because it is what the model acts on
/// and recency is where models look for it.
fn render(
    library: &SkillLibrary,
    invoked: &[Invocation],
    unknown: &[String],
    task: &str,
) -> String {
    let mut out = String::new();

    if !invoked.is_empty() {
        let named: Vec<String> = invoked
            .iter()
            .map(|entry| format!("`/{}`", entry.name))
            .collect();
        out.push_str(&format!(
            "The operator invoked {} for this task. The procedure below is in force from here \
             on: follow it as written, in preference to your own defaults, for the work it \
             covers. It does not widen your permissions -- if a step needs a tool you were not \
             given, say so instead of substituting another. Do not re-load it with the `skill` \
             tool; you already have it.\n",
            named.join(" and "),
        ));

        for entry in invoked {
            let Some(skill) = library.get(&entry.name) else {
                continue;
            };
            out.push_str(&format!("\n## Skill: `/{}`\n\n", skill.name));
            out.push_str(&substitute(&skill.instructions, &entry.args));
            out.push('\n');
            if !skill.allowed_tools.is_empty() {
                out.push_str(&format!(
                    "\nTools this procedure expects: {}. Anything else it needs, it does not \
                     have.\n",
                    skill.allowed_tools.join(", "),
                ));
            }
        }
    }

    if !unknown.is_empty() {
        let available: Vec<String> = library
            .names()
            .iter()
            .map(|name| format!("`/{name}`"))
            .collect();
        out.push_str(&format!(
            "\nNote: `/{}` is not a skill on this agent. Available: {}. Carry out the task as \
             written, and say which command was meant if it matters.\n",
            unknown.join("`, `/"),
            available.join(", "),
        ));
    }

    out.push_str("\n## Task\n\n");
    if task.is_empty() {
        // A bare `/incident-triage` is still an instruction: carry the
        // procedure out. An empty task would leave the model guessing.
        let named: Vec<String> = invoked
            .iter()
            .map(|entry| format!("`/{}`", entry.name))
            .collect();
        out.push_str(&format!(
            "Carry out the {} procedure now, on the current state of things, and report what \
             it produces.",
            named.join(" and "),
        ));
    } else {
        out.push_str(task);
    }
    out.push('\n');
    out
}

/// Fill `$ARGUMENTS` and `$1`..`$9` from what was typed after the command.
///
/// Splitting on whitespace is the whole of the argument grammar. A skill that
/// needs structure should read it out of the task text, not out of a shell-like
/// quoting scheme nobody would remember at 3am.
fn substitute(instructions: &str, args: &str) -> String {
    if !instructions.contains('$') {
        return instructions.to_string();
    }

    let words: Vec<&str> = args.split_whitespace().collect();
    let mut out = instructions.replace(
        "$ARGUMENTS",
        if args.trim().is_empty() {
            NONE_GIVEN
        } else {
            args.trim()
        },
    );
    for position in 1..=9usize {
        let placeholder = format!("${position}");
        if out.contains(&placeholder) {
            out = out.replace(&placeholder, words.get(position - 1).unwrap_or(&NONE_GIVEN));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use crate::skills::{Skill, SkillLibrary};

    fn library() -> SkillLibrary {
        let mut library = SkillLibrary::default();
        library.insert(
            Skill::parse(
                "---\nname: incident-triage\ndescription: triage an alert\nallowed-tools: http_request\n---\n\nTRIAGE-BODY: read the alert first.",
                "incident-triage",
            )
            .unwrap(),
        );
        library.insert(
            Skill::parse(
                "---\nname: data-report\ndescription: build a report\n---\n\nREPORT-BODY: one query per section.",
                "data-report",
            )
            .unwrap(),
        );
        library
    }

    // -- the leading command ------------------------------------------------

    #[test]
    fn a_leading_slash_command_loads_that_skill_without_asking_the_model() {
        let expansion = library().expand_invocations("/incident-triage");

        assert_eq!(expansion.invoked, vec!["incident-triage"]);
        assert!(expansion.unknown.is_empty());
        assert!(
            expansion
                .prompt
                .contains("TRIAGE-BODY: read the alert first."),
            "the instructions must be in the prompt itself: {}",
            expansion.prompt
        );
        assert!(
            !expansion.prompt.contains("REPORT-BODY"),
            "only the invoked skill is inlined: {}",
            expansion.prompt
        );
    }

    #[test]
    fn the_text_after_the_command_is_the_task() {
        let expansion = library().expand_invocations("/incident-triage checkout is returning 500s");

        assert_eq!(expansion.invoked, vec!["incident-triage"]);
        assert!(expansion.prompt.contains("checkout is returning 500s"));
        assert!(
            !expansion.prompt.contains("/incident-triage checkout"),
            "the command word is consumed, not left in the task: {}",
            expansion.prompt
        );
    }

    #[test]
    fn a_bare_command_still_states_a_task() {
        // `/incident-triage` with nothing after it is an instruction to carry
        // out the procedure, not an empty prompt.
        let expansion = library().expand_invocations("/incident-triage");
        assert!(
            expansion.prompt.to_lowercase().contains("incident-triage"),
            "{}",
            expansion.prompt
        );
        assert!(!expansion.prompt.trim().is_empty());
    }

    #[test]
    fn the_command_is_matched_regardless_of_case() {
        let expansion = library().expand_invocations("/Incident-Triage look at prod");
        assert_eq!(expansion.invoked, vec!["incident-triage"]);
    }

    #[test]
    fn several_commands_combine_in_the_order_typed() {
        let expansion =
            library().expand_invocations("/data-report then /incident-triage on the result");

        assert_eq!(expansion.invoked, vec!["data-report", "incident-triage"]);
        assert!(expansion.prompt.contains("REPORT-BODY"));
        assert!(expansion.prompt.contains("TRIAGE-BODY"));
    }

    #[test]
    fn the_same_command_typed_twice_is_inlined_once() {
        let expansion =
            library().expand_invocations("/data-report for june, then /data-report for july");

        assert_eq!(expansion.invoked, vec!["data-report"]);
        assert_eq!(
            expansion.prompt.matches("REPORT-BODY").count(),
            1,
            "{}",
            expansion.prompt
        );
    }

    // -- mid-sentence mentions ---------------------------------------------

    #[test]
    fn a_command_mentioned_mid_sentence_still_invokes_and_leaves_the_sentence_readable() {
        let expansion = library().expand_invocations("please use /data-report on this csv");

        assert_eq!(expansion.invoked, vec!["data-report"]);
        assert!(
            expansion
                .prompt
                .contains("please use /data-report on this csv"),
            "an inline mention reads as part of the task: {}",
            expansion.prompt
        );
    }

    #[test]
    fn trailing_punctuation_does_not_hide_a_command() {
        let expansion = library().expand_invocations("run /data-report, then stop");
        assert_eq!(expansion.invoked, vec!["data-report"]);
    }

    // -- what must never be mistaken for a command --------------------------

    #[test]
    fn a_filesystem_path_is_not_a_command() {
        let prompt = "read /var/log/app.log and /incident-triage.md notes";
        let expansion = library().expand_invocations(prompt);

        assert!(expansion.invoked.is_empty(), "{:?}", expansion.invoked);
        assert!(expansion.unknown.is_empty(), "{:?}", expansion.unknown);
        assert_eq!(
            expansion.prompt, prompt,
            "an untouched prompt stays byte-identical"
        );
    }

    #[test]
    fn a_url_path_segment_is_not_a_command() {
        let prompt = "fetch https://example.test/data-report and summarise";
        let expansion = library().expand_invocations(prompt);

        assert!(expansion.invoked.is_empty());
        assert_eq!(expansion.prompt, prompt);
    }

    #[test]
    fn a_slash_inside_a_word_is_not_a_command() {
        let prompt = "decide and/or escalate";
        assert!(library().expand_invocations(prompt).invoked.is_empty());
    }

    #[test]
    fn a_quoted_command_is_discussed_rather_than_run() {
        // Backticks are how an operator writes *about* a command.
        let prompt = "what does `/incident-triage` do?";
        let expansion = library().expand_invocations(prompt);
        assert!(expansion.invoked.is_empty(), "{:?}", expansion.invoked);
        assert_eq!(expansion.prompt, prompt);
    }

    #[test]
    fn a_prompt_without_any_command_is_passed_through_untouched() {
        let prompt = "the checkout API is erroring, write it up";
        let expansion = library().expand_invocations(prompt);

        assert_eq!(expansion.prompt, prompt);
        assert!(
            expansion.is_empty(),
            "nothing to expand means nothing changed"
        );
    }

    // -- typos --------------------------------------------------------------

    #[test]
    fn an_unknown_leading_command_is_reported_with_what_does_exist() {
        let expansion = library().expand_invocations("/incident-triag prod is down");

        assert!(expansion.invoked.is_empty());
        assert_eq!(expansion.unknown, vec!["incident-triag"]);
        assert!(
            expansion.prompt.contains("incident-triage"),
            "the correction has to be reachable from the prompt: {}",
            expansion.prompt
        );
        assert!(
            expansion.prompt.contains("prod is down"),
            "the task survives the typo: {}",
            expansion.prompt
        );
    }

    #[test]
    fn an_unknown_command_mid_sentence_is_left_alone() {
        // Mid-sentence, a slash word is far more likely to be prose or a path
        // than a mistyped command; complaining about it would be noise.
        let prompt = "check the /health endpoint";
        let expansion = library().expand_invocations(prompt);

        assert!(expansion.unknown.is_empty(), "{:?}", expansion.unknown);
        assert_eq!(expansion.prompt, prompt);
    }

    // -- arguments ----------------------------------------------------------

    #[test]
    fn arguments_are_substituted_into_the_skill_body() {
        let mut library = SkillLibrary::default();
        library.insert(
            Skill::parse(
                "---\nname: greet\ndescription: greet someone\n---\n\nGreet $1 in $ARGUMENTS.",
                "greet",
            )
            .unwrap(),
        );

        let expansion = library.expand_invocations("/greet alice warmly");
        assert!(
            expansion.prompt.contains("Greet alice in alice warmly."),
            "{}",
            expansion.prompt
        );
    }

    #[test]
    fn a_placeholder_with_no_argument_says_so_rather_than_vanishing() {
        let mut library = SkillLibrary::default();
        library.insert(
            Skill::parse(
                "---\nname: greet\ndescription: greet someone\n---\n\nGreet $1.",
                "greet",
            )
            .unwrap(),
        );

        let expansion = library.expand_invocations("/greet");
        assert!(
            expansion.prompt.contains("(none given)"),
            "an unfilled placeholder must read as missing: {}",
            expansion.prompt
        );
        assert!(!expansion.prompt.contains("$1"), "{}", expansion.prompt);
    }

    // -- what the expansion tells the model --------------------------------

    #[test]
    fn the_expansion_says_the_procedure_binds_and_grants_nothing() {
        let expansion = library().expand_invocations("/incident-triage");
        let prompt = expansion.prompt.to_lowercase();

        assert!(prompt.contains("follow"), "{prompt}");
        assert!(
            prompt.contains("does not") || prompt.contains("do not"),
            "the limit on a skill has to travel with it: {prompt}"
        );
    }

    #[test]
    fn an_empty_library_invokes_nothing() {
        let expansion = SkillLibrary::default().expand_invocations("/incident-triage now");
        assert!(expansion.is_empty());
        assert_eq!(expansion.prompt, "/incident-triage now");
    }

    // -- end to end, through a real run -------------------------------------

    use crate::llm::ReactLoop;
    use crate::llm::engine::testing::ScriptedBrain;
    use crate::tools::registry::ToolRegistry;
    use std::sync::Arc;

    fn loop_with_skills(brain: Arc<ScriptedBrain>, library: SkillLibrary) -> ReactLoop {
        ReactLoop::new(brain, Arc::new(ToolRegistry::new()), 5)
            .with_preamble(library.catalog())
            .with_skills(Arc::new(library))
    }

    #[tokio::test]
    async fn a_command_puts_the_procedure_in_the_first_message_the_model_sees() {
        // The point of the whole mechanism: no completion is spent deciding,
        // and no tool round-trip is spent loading. Turn one already has it.
        let brain = Arc::new(ScriptedBrain::always_text("test-model", "triaged"));
        let agent = loop_with_skills(Arc::clone(&brain), library());

        let run = agent
            .run("/incident-triage checkout is returning 500s")
            .await
            .expect("run succeeds");

        assert_eq!(run.turns, 1, "no turn is spent selecting a named procedure");
        assert!(run.tool_calls.is_empty(), "{:?}", run.tool_calls);
        assert_eq!(run.invoked_skills, vec!["incident-triage"]);

        let first = &brain.seen_histories.lock().unwrap()[0];
        let sent = serde_json::to_string(first).expect("history serializes");
        assert!(sent.contains("TRIAGE-BODY"), "{sent}");
        assert!(sent.contains("checkout is returning 500s"), "{sent}");
        assert!(
            !sent.contains("REPORT-BODY"),
            "an uninvoked skill stays out of the run: {sent}"
        );
    }

    #[tokio::test]
    async fn a_prompt_with_no_command_reaches_the_model_exactly_as_written() {
        // Every prompt in the system passes through this path, so the no-op
        // case has to be a true no-op.
        let brain = Arc::new(ScriptedBrain::always_text("test-model", "done"));
        let agent = loop_with_skills(Arc::clone(&brain), library());
        let prompt = "the checkout API is erroring, write it up";

        let run = agent.run(prompt).await.expect("run succeeds");

        assert!(run.invoked_skills.is_empty());
        let first = &brain.seen_histories.lock().unwrap()[0];
        assert_eq!(first[0].rag_text().as_deref(), Some(prompt));
    }

    #[tokio::test]
    async fn a_loop_with_no_library_leaves_slash_text_alone() {
        let brain = Arc::new(ScriptedBrain::always_text("test-model", "done"));
        let agent = ReactLoop::new(
            Arc::clone(&brain) as Arc<_>,
            Arc::new(ToolRegistry::new()),
            5,
        );

        let run = agent.run("/incident-triage now").await.expect("runs");

        assert!(run.invoked_skills.is_empty());
        let first = &brain.seen_histories.lock().unwrap()[0];
        assert_eq!(first[0].rag_text().as_deref(), Some("/incident-triage now"));
    }

    #[tokio::test]
    async fn a_command_is_resolved_in_the_latest_message_of_a_conversation() {
        // Multi-turn callers hand the loop a history, not a string; a command
        // typed on the third message has to work like one typed on the first.
        use rig_core::completion::Message;

        let brain = Arc::new(ScriptedBrain::always_text("test-model", "reported"));
        let agent = loop_with_skills(Arc::clone(&brain), library());

        let run = agent
            .run_with_history(vec![
                Message::user("what happened last night?"),
                Message::assistant("a deploy at 14:20"),
                Message::user("/data-report on that window"),
            ])
            .await
            .expect("run succeeds");

        assert_eq!(run.invoked_skills, vec!["data-report"]);
        let first = &brain.seen_histories.lock().unwrap()[0];
        assert_eq!(first.len(), 3, "the conversation is preserved");
        assert!(
            first[0].rag_text().unwrap().contains("what happened"),
            "earlier turns are untouched"
        );
        assert!(first[2].rag_text().unwrap().contains("REPORT-BODY"));
    }

    #[tokio::test]
    async fn an_invoked_skill_grants_no_tool_it_was_denied() {
        // `/incident-triage` names `http_request` in its frontmatter. Typing
        // the command must not put that tool on the belt: policy is Rust, and
        // it does not read the conversation.
        let brain = Arc::new(ScriptedBrain::always_text("test-model", "triaged"));
        let agent = loop_with_skills(Arc::clone(&brain), library());

        agent.run("/incident-triage now").await.expect("runs");

        let offered = &brain.seen_tools.lock().unwrap()[0];
        assert!(
            offered.is_empty(),
            "no tool appeared from a skill: {offered:?}"
        );
    }

    #[tokio::test]
    async fn an_unknown_command_still_runs_the_task_and_names_the_real_ones() {
        let brain = Arc::new(ScriptedBrain::always_text("test-model", "did it"));
        let agent = loop_with_skills(Arc::clone(&brain), library());

        let run = agent
            .run("/incident-triag prod is down")
            .await
            .expect("a typo does not fail the run");

        assert_eq!(run.output, "did it");
        assert!(run.invoked_skills.is_empty());
        let first = &brain.seen_histories.lock().unwrap()[0];
        let sent = first[0].rag_text().unwrap();
        assert!(sent.contains("/incident-triage"), "{sent}");
        assert!(sent.contains("prod is down"), "{sent}");
    }

    #[tokio::test]
    async fn the_outcome_reports_which_procedures_were_invoked() {
        // Whether the runbook was followed is the first question asked of an
        // incident writeup, and the answer has to leave the process.
        use crate::llm::RunOutcome;

        let brain = Arc::new(ScriptedBrain::always_text("test-model", "triaged"));
        let agent = loop_with_skills(brain, library());
        let run = agent.run("/incident-triage now").await.expect("runs");

        let outcome = RunOutcome::from_result(Ok(run), Some("corr-1".into()));
        let json = serde_json::to_value(&outcome).expect("serializes");
        assert_eq!(json["invoked_skills"][0], "incident-triage");
    }
}
