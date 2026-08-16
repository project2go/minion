//! Skills: the procedures an agent loads at run time.
//!
//! A skill is a markdown file with YAML-ish frontmatter -- the same shape the
//! Claude Code CLI uses:
//!
//! ```text
//! ---
//! name: incident-triage
//! description: Use when a production alert fires and the cause must be found.
//! allowed-tools: http_request, sql_query
//! ---
//!
//! 1. Read the alert payload before touching anything.
//! 2. Correlate with the deploy log.
//! ```
//!
//! Skills are *not* tool permissions and they are not a fixed system prompt.
//! They are procedural knowledge -- how this operator wants a class of work
//! thought about, which tool to reach for first, what to refuse -- and the
//! model selects them per task.
//!
//! ## Progressive disclosure
//!
//! Only the catalogue (name plus one-line description) goes into the system
//! prompt. The instructions arrive when the model calls [`tool::SkillTool`]
//! with the names it judges relevant. That is what makes a library of thirty
//! skills affordable: an unused skill costs one line of context, not a page.
//!
//! ## Combination
//!
//! Loading is additive and repeatable. A task that is half report and half
//! incident work loads both skills in one call and follows both, which is why
//! the tool takes a list rather than a single name.
//!
//! ## Precedence
//!
//! A loaded skill outranks the model's general habits for that piece of work,
//! and it never outranks the runtime: tool policy, the filesystem sandbox and
//! the turn budget are enforced in Rust, so a skill cannot grant a capability
//! its worker was denied. `allowed-tools` in the frontmatter is therefore a
//! *hint* to the model about which tools the procedure expects, not a grant.

pub mod invoke;
pub mod tool;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tracing::{info, warn};

use crate::config::SkillsConfig;
use crate::error::{MinionError, Result};

/// The tool a model calls to load skill instructions.
pub const SKILL_TOOL_NAME: &str = "skill";

/// Appended when a skill body exceeds the configured ceiling.
const TRUNCATION_NOTICE: &str = "\n\n[skill instructions truncated: the file exceeds the \
     configured skills.max_skill_bytes limit]";

/// Filenames that make a directory a skill, in preference order.
const SKILL_FILENAMES: [&str; 2] = ["SKILL.md", "skill.md"];

/// One procedure, as parsed from disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skill {
    /// Slug the model names to load this skill.
    pub name: String,
    /// One line saying *when* to use it. This is the only part the model sees
    /// before choosing, so it describes a situation rather than a topic.
    pub description: String,
    /// The body: everything after the frontmatter, verbatim.
    pub instructions: String,
    /// Tools the procedure expects to use. Advisory -- policy still decides.
    pub allowed_tools: Vec<String>,
    /// Where it came from, for diagnostics.
    pub source: Option<PathBuf>,
}

impl Skill {
    /// Parse a skill file, defaulting the name from where it was found.
    pub fn parse(text: &str, fallback_name: &str) -> Result<Self> {
        Self::parse_with_limit(text, fallback_name, usize::MAX)
    }

    /// Parse, capping the instruction body at `max_bytes`.
    ///
    /// A skill is re-sent with every subsequent turn once loaded, so an
    /// operator who drops a 4 MB runbook into the skills directory must cost
    /// the run a truncation notice rather than its whole context window.
    pub fn parse_with_limit(text: &str, fallback_name: &str, max_bytes: usize) -> Result<Self> {
        let (frontmatter, body) = split_frontmatter(text).ok_or_else(|| {
            MinionError::Config(format!(
                "skill `{fallback_name}`: missing `---` frontmatter block; a skill file starts \
                 with `---`, a `name`/`description` pair, and a closing `---`"
            ))
        })?;

        let fields = parse_frontmatter(frontmatter);

        let name = fields
            .get("name")
            .map(String::as_str)
            .unwrap_or(fallback_name)
            .trim()
            .to_string();
        validate_name(&name, fallback_name)?;

        let description = fields
            .get("description")
            .map(|d| d.trim())
            .filter(|d| !d.is_empty())
            .ok_or_else(|| {
                MinionError::Config(format!(
                    "skill `{name}`: frontmatter needs a `description`; it is the only text the \
                     model sees when deciding whether this skill applies"
                ))
            })?
            .to_string();

        let body = body.trim();
        if body.is_empty() {
            return Err(MinionError::Config(format!(
                "skill `{name}`: no instructions below the frontmatter"
            )));
        }

        let allowed_tools = fields
            .get("allowed-tools")
            .map(|value| parse_list(value))
            .unwrap_or_default();

        Ok(Self {
            name,
            description,
            instructions: truncate(body, max_bytes),
            allowed_tools,
            source: None,
        })
    }

    /// Read a skill from a file, naming it after the file when the frontmatter
    /// does not.
    pub fn read(path: &Path, max_bytes: usize) -> Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let fallback = fallback_name(path);
        let mut skill = Self::parse_with_limit(&text, &fallback, max_bytes)?;
        skill.source = Some(path.to_path_buf());
        Ok(skill)
    }

    /// The catalogue line: enough to choose by, not enough to act on.
    fn summary_line(&self) -> String {
        format!("- `{}`: {}", self.name, one_line(&self.description))
    }
}

/// The skills one worker may load, keyed by name.
///
/// Cheap to share: workers hold an `Arc` of their own subset, and the subsets
/// share the parsed skills themselves.
#[derive(Debug, Clone, Default)]
pub struct SkillLibrary {
    skills: BTreeMap<String, Arc<Skill>>,
}

impl SkillLibrary {
    /// Load every configured directory, logging what it could not use.
    ///
    /// A broken skill file never stops the process: an agent with nine good
    /// procedures and one typo should start with nine, loudly.
    pub fn load(config: &SkillsConfig) -> Self {
        if !config.enabled {
            info!("skills disabled by configuration");
            return Self::default();
        }
        let (library, problems) = Self::from_dirs(&config.dirs, config.max_skill_bytes);
        for problem in &problems {
            warn!(problem, "skill ignored");
        }
        info!(skills = ?library.names(), "skill library loaded");
        library
    }

    /// Load from directories, most-specific first. Returns the library and one
    /// message per file that could not be used.
    pub fn from_dirs<P: AsRef<Path>>(dirs: &[P], max_bytes: usize) -> (Self, Vec<String>) {
        let mut library = Self::default();
        let mut problems = Vec::new();

        for dir in dirs {
            let dir = dir.as_ref();
            let entries = match std::fs::read_dir(dir) {
                Ok(entries) => entries,
                // An absent skills directory is the common case for a
                // deployment that does not use them; it is not a fault.
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    problems.push(format!("cannot read skills directory {dir:?}: {error}"));
                    continue;
                }
            };

            let mut paths: Vec<PathBuf> = Vec::new();
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    if let Some(file) = SKILL_FILENAMES
                        .iter()
                        .map(|name| path.join(name))
                        .find(|candidate| candidate.is_file())
                    {
                        paths.push(file);
                    }
                } else if is_markdown(&path) {
                    paths.push(path);
                }
            }
            paths.sort();

            for path in paths {
                match Skill::read(&path, max_bytes) {
                    Ok(skill) => {
                        // First directory wins: the list is ordered
                        // most-specific first, so a project skill shadows a
                        // shared one of the same name.
                        if let Some(existing) = library.skills.get(&skill.name) {
                            problems.push(format!(
                                "skill `{}` in {:?} is shadowed by the one from {:?}",
                                skill.name,
                                path,
                                existing.source.as_deref().unwrap_or(Path::new("<memory>"))
                            ));
                            continue;
                        }
                        library.insert(skill);
                    }
                    Err(error) => problems.push(format!("{}: {error}", path.display())),
                }
            }
        }

        (library, problems)
    }

    pub fn insert(&mut self, skill: Skill) -> &mut Self {
        self.skills.insert(skill.name.clone(), Arc::new(skill));
        self
    }

    pub fn get(&self, name: &str) -> Option<&Arc<Skill>> {
        self.skills.get(name.trim())
    }

    pub fn names(&self) -> Vec<String> {
        self.skills.keys().cloned().collect()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<Skill>> {
        self.skills.values()
    }

    pub fn len(&self) -> usize {
        self.skills.len()
    }

    pub fn is_empty(&self) -> bool {
        self.skills.is_empty()
    }

    /// The view one worker gets. An empty selection means every skill;
    /// otherwise only those named, plus the names that matched nothing.
    pub fn subset<S: AsRef<str>>(&self, selected: &[S]) -> (Self, Vec<String>) {
        let wanted: Vec<&str> = selected
            .iter()
            .map(|s| s.as_ref().trim())
            .filter(|s| !s.is_empty())
            .collect();

        if wanted.is_empty() {
            return (self.clone(), Vec::new());
        }

        let mut subset = Self::default();
        let mut unknown = Vec::new();
        for name in wanted {
            match self.skills.get(name) {
                Some(skill) => {
                    subset.skills.insert(name.to_string(), Arc::clone(skill));
                }
                None => unknown.push(name.to_string()),
            }
        }
        (subset, unknown)
    }

    /// Resolve the `/name` commands in a prompt, inlining the procedures the
    /// operator named. See [`invoke`].
    pub fn expand_invocations(&self, prompt: &str) -> invoke::Expansion {
        invoke::expand(self, prompt)
    }

    /// The block appended to the system prompt.
    ///
    /// Deliberately a *procedure*, not an inventory: it tells the model when to
    /// look, how to load, how loaded instructions rank against its own
    /// defaults, and that it may not infer contents from a name.
    pub fn catalog(&self) -> String {
        if self.is_empty() {
            return String::new();
        }

        let entries: Vec<String> = self.iter().map(|skill| skill.summary_line()).collect();

        format!(
            "\n\n## Skills\n\n\
             You have skills: procedures written by this operator for specific kinds of work. \
             Listed below is each skill's name and when it applies -- the instructions \
             themselves are not loaded yet.\n\n\
             {entries}\n\n\
             Before you start work, check this list against the task. If one or more entries \
             apply, call `{tool}` with their names, read what comes back, and work that way. \
             Load several at once when a task spans them; their instructions combine. \
             While a skill is loaded its instructions outrank your own defaults and the general \
             guidance above for the work it covers, including which tool to reach for. \
             They never outrank the runtime: tool policy, the filesystem sandbox and the turn \
             budget are enforced outside the conversation, so a skill cannot widen what you may \
             do -- if a procedure calls for a tool you do not have, say so instead of working \
             around it. Never guess a skill's contents from its name, and do not claim to have \
             followed one you did not load.\n\n\
             An operator can also name a skill directly by typing `/<name>` -- `/{first}`, for \
             instance. When they do, that procedure is already in your task text and already \
             binding: follow it, and do not call `{tool}` to load it again.",
            entries = entries.join("\n"),
            tool = SKILL_TOOL_NAME,
            first = self
                .iter()
                .next()
                .map(|skill| skill.name.as_str())
                .unwrap_or("name"),
        )
    }
}

// ---------------------------------------------------------------------------
// Frontmatter
// ---------------------------------------------------------------------------

/// Split `---\n...\n---\n` off the front. `None` when the file does not open
/// with a frontmatter block.
fn split_frontmatter(text: &str) -> Option<(&str, &str)> {
    let text = text.trim_start_matches('\u{feff}').trim_start();
    let rest = text.strip_prefix("---")?;
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))?;

    let mut offset = 0;
    for line in rest.split_inclusive('\n') {
        let trimmed = line.trim_end_matches(['\r', '\n']).trim_end();
        if trimmed == "---" || trimmed == "..." {
            return Some((&rest[..offset], &rest[offset + line.len()..]));
        }
        offset += line.len();
    }
    None
}

/// The handful of YAML we accept: `key: value` per line, `#` comments, and
/// quoted or inline-list values. Anything richer belongs in the body, so this
/// stays a parser we can reason about rather than a YAML dependency.
fn parse_frontmatter(block: &str) -> BTreeMap<String, String> {
    let mut fields = BTreeMap::new();
    for line in block.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let key = key.trim().to_ascii_lowercase().replace('_', "-");
        if key.is_empty() {
            continue;
        }
        fields.insert(key, unquote(value.trim()).to_string());
    }
    fields
}

fn unquote(value: &str) -> &str {
    for quote in ['"', '\''] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|v| v.strip_suffix(quote))
        {
            return inner;
        }
    }
    value
}

/// `[a, b]`, `a, b`, and `a b` all mean the same list.
fn parse_list(value: &str) -> Vec<String> {
    value
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .split([',', ' '])
        .map(|item| unquote(item.trim()).trim().to_string())
        .filter(|item| !item.is_empty())
        .collect()
}

/// Names are typed back to us by a model, so they stay lowercase slugs.
fn validate_name(name: &str, source: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name.starts_with(|c: char| c.is_ascii_lowercase() || c.is_ascii_digit())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_');
    if ok {
        return Ok(());
    }
    Err(MinionError::Config(format!(
        "skill from `{source}`: name `{name}` is not usable; use a lowercase slug such as \
         `incident-triage` (a model has to type it back exactly)"
    )))
}

/// `foo/SKILL.md` is named for its directory; `foo.md` for its stem.
fn fallback_name(path: &Path) -> String {
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();
    if stem == "skill"
        && let Some(parent) = path.parent().and_then(Path::file_name)
    {
        return parent.to_string_lossy().to_ascii_lowercase();
    }
    stem
}

fn is_markdown(path: &Path) -> bool {
    path.extension()
        .map(|ext| ext.eq_ignore_ascii_case("md") || ext.eq_ignore_ascii_case("markdown"))
        .unwrap_or(false)
}

/// Cut on a char boundary and say that it happened.
fn truncate(body: &str, max_bytes: usize) -> String {
    if body.len() <= max_bytes {
        return body.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{TRUNCATION_NOTICE}", &body[..end])
}

/// Descriptions land in a bulleted catalogue; a stray newline would break it.
fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRIAGE: &str = "---\n\
name: incident-triage\n\
description: Use when a production alert fires and the cause must be found.\n\
allowed-tools: http_request, sql_query\n\
---\n\
\n\
# Incident triage\n\
\n\
1. Read the alert payload before touching anything.\n\
2. Correlate with the deploy log.\n";

    fn write(dir: &std::path::Path, relative: &str, body: &str) {
        let path = dir.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }

    fn skill_text(name: &str, description: &str) -> String {
        format!("---\nname: {name}\ndescription: {description}\n---\n\nDo the {name} thing.\n")
    }

    // -- parsing ------------------------------------------------------------

    #[test]
    fn a_skill_is_frontmatter_plus_a_markdown_body() {
        let skill = Skill::parse(TRIAGE, "incident-triage").expect("parses");

        assert_eq!(skill.name, "incident-triage");
        assert!(skill.description.starts_with("Use when a production alert"));
        assert_eq!(skill.allowed_tools, vec!["http_request", "sql_query"]);
        // The body is the instruction text, verbatim and without frontmatter.
        assert!(skill.instructions.starts_with("# Incident triage"));
        assert!(
            skill
                .instructions
                .contains("Correlate with the deploy log.")
        );
        assert!(
            !skill.instructions.contains("description:"),
            "frontmatter must not leak into the instructions: {}",
            skill.instructions
        );
    }

    #[test]
    fn a_file_without_frontmatter_is_rejected() {
        let error = Skill::parse("# just a document\n\ndo things", "doc").unwrap_err();
        assert!(error.to_string().contains("frontmatter"), "{error}");
    }

    #[test]
    fn a_skill_without_a_description_is_rejected() {
        // The description is the only thing the model sees before choosing;
        // a skill without one can never be selected.
        let error = Skill::parse("---\nname: nameless\n---\n\nbody", "nameless").unwrap_err();
        assert!(error.to_string().contains("description"), "{error}");
    }

    #[test]
    fn an_empty_body_is_rejected() {
        let error =
            Skill::parse("---\nname: hollow\ndescription: nothing\n---\n\n", "hollow").unwrap_err();
        assert!(error.to_string().contains("instructions"), "{error}");
    }

    #[test]
    fn the_name_falls_back_to_the_file_it_came_from() {
        let skill = Skill::parse("---\ndescription: from the path\n---\n\nbody", "sql-report")
            .expect("parses");
        assert_eq!(skill.name, "sql-report");
    }

    #[test]
    fn a_name_that_is_not_a_slug_is_rejected() {
        // Names are addresses the model types back to us; keep them typable.
        let error =
            Skill::parse("---\nname: Not A Slug!\ndescription: x\n---\n\nbody", "x").unwrap_err();
        assert!(error.to_string().contains("name"), "{error}");
    }

    #[test]
    fn quoted_and_underscored_frontmatter_keys_are_accepted() {
        let skill = Skill::parse(
            "---\nname: \"quoted-name\"\ndescription: 'single quoted'\nallowed_tools: [a, b]\n---\n\nbody",
            "fallback",
        )
        .expect("parses");
        assert_eq!(skill.name, "quoted-name");
        assert_eq!(skill.description, "single quoted");
        assert_eq!(skill.allowed_tools, vec!["a", "b"]);
    }

    #[test]
    fn an_oversized_body_is_truncated_rather_than_blowing_the_context() {
        let long = format!(
            "---\nname: long\ndescription: big\n---\n\n{}",
            "x".repeat(10_000)
        );
        let skill = Skill::parse_with_limit(&long, "long", 500).expect("parses");
        assert!(skill.instructions.len() < 700, "body must be capped");
        assert!(skill.instructions.contains("truncated"), "say so");
    }

    // -- the library --------------------------------------------------------

    #[test]
    fn both_the_directory_and_the_flat_layout_are_discovered() {
        let dir = tempfile::tempdir().unwrap();
        write(
            dir.path(),
            "incident-triage/SKILL.md",
            &skill_text("incident-triage", "triage alerts"),
        );
        write(
            dir.path(),
            "sql-report.md",
            &skill_text("sql-report", "write a report from the warehouse"),
        );
        write(dir.path(), "notes.txt", "not a skill");

        let (library, problems) = SkillLibrary::from_dirs(&[dir.path()], 64 * 1024);
        assert_eq!(library.names(), vec!["incident-triage", "sql-report"]);
        assert!(problems.is_empty(), "{problems:?}");
    }

    #[test]
    fn a_malformed_skill_is_reported_but_does_not_hide_the_others() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "good.md", &skill_text("good", "a usable skill"));
        write(dir.path(), "broken.md", "no frontmatter here");

        let (library, problems) = SkillLibrary::from_dirs(&[dir.path()], 64 * 1024);
        assert_eq!(library.names(), vec!["good"]);
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("broken.md"), "{problems:?}");
    }

    #[test]
    fn the_first_directory_wins_on_a_name_collision() {
        // Directories are listed most-specific first, so a project skill
        // overrides a shared one of the same name.
        let project = tempfile::tempdir().unwrap();
        let shared = tempfile::tempdir().unwrap();
        write(
            project.path(),
            "review.md",
            &skill_text("review", "project rules"),
        );
        write(
            shared.path(),
            "review.md",
            &skill_text("review", "shared rules"),
        );

        let (library, problems) =
            SkillLibrary::from_dirs(&[project.path(), shared.path()], 64 * 1024);
        assert_eq!(library.get("review").unwrap().description, "project rules");
        assert_eq!(problems.len(), 1, "the shadowing is reported: {problems:?}");
    }

    #[test]
    fn a_missing_directory_is_not_an_error() {
        let (library, problems) =
            SkillLibrary::from_dirs(&[std::path::Path::new("/nope/not/here")], 64 * 1024);
        assert!(library.is_empty());
        assert!(problems.is_empty(), "an absent skills dir is normal");
    }

    // -- per-worker selection ----------------------------------------------

    fn two_skill_library() -> SkillLibrary {
        let mut library = SkillLibrary::default();
        library.insert(Skill::parse(&skill_text("alpha", "the alpha job"), "alpha").unwrap());
        library.insert(Skill::parse(&skill_text("beta", "the beta job"), "beta").unwrap());
        library
    }

    #[test]
    fn selecting_nothing_gives_a_worker_every_skill() {
        let (subset, unknown) = two_skill_library().subset::<&str>(&[]);
        assert_eq!(subset.names(), vec!["alpha", "beta"]);
        assert!(unknown.is_empty());
    }

    #[test]
    fn a_worker_can_be_scoped_to_named_skills_and_typos_are_reported() {
        let (subset, unknown) =
            two_skill_library().subset(&["alpha".to_string(), "gamma".to_string()]);
        assert_eq!(subset.names(), vec!["alpha"]);
        assert_eq!(unknown, vec!["gamma"]);
    }

    // -- the catalogue injected into the system prompt ----------------------

    #[test]
    fn the_catalogue_lists_names_and_descriptions_but_never_the_instructions() {
        let catalog = two_skill_library().catalog();
        assert!(catalog.contains("alpha"));
        assert!(catalog.contains("the alpha job"));
        assert!(catalog.contains("beta"));
        assert!(
            !catalog.contains("Do the alpha thing"),
            "instructions are loaded on demand, not up front: {catalog}"
        );
        assert!(
            catalog.contains(SKILL_TOOL_NAME),
            "the catalogue must say how to load one: {catalog}"
        );
    }

    #[test]
    fn an_empty_library_contributes_nothing_to_the_prompt() {
        assert!(SkillLibrary::default().catalog().is_empty());
    }
    /// The catalogue cost the README quotes, in bytes.
    ///
    /// Pinned because it went stale once already: the prompt cost is the whole
    /// argument for progressive disclosure, and a number nobody checks is worse
    /// than no number. If this fails because the protocol text changed
    /// deliberately, update both the constant and the README figure.
    const README_CATALOG_BYTES: usize = 1_427;

    #[test]
    fn the_catalogue_costs_what_the_readme_says_it_costs() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("skills");
        let (library, _) = SkillLibrary::from_dirs(&[dir], 64 * 1024);
        let bodies: usize = library.iter().map(|s| s.instructions.len()).sum();

        assert_eq!(
            library.catalog().len(),
            README_CATALOG_BYTES,
            "the prompt cost of the shipped skills changed; update the figure in \
             README.md, under `What reaches the model, and what it costs`, to match"
        );
        assert_eq!(bodies, 3_011, "and the instruction total quoted beside it");
    }

    #[test]
    fn the_skills_shipped_with_the_repository_load() {
        // The examples are documentation that has to keep working: a skill
        // file that stopped parsing would be a silently missing procedure.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("skills");
        let (library, problems) = SkillLibrary::from_dirs(&[dir], 64 * 1024);

        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(library.names(), vec!["data-report", "incident-triage"]);
        assert!(
            library
                .get("incident-triage")
                .unwrap()
                .description
                .to_lowercase()
                .starts_with("use when"),
            "a description says when to reach for the skill, not what it is about"
        );
    }
}
