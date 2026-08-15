//! Which tools a given agent is allowed to call.
//!
//! Two lists, with one rule that decides every conflict: **deny always wins.**
//!
//! That asymmetry is deliberate. An allowlist is a statement about what a
//! worker is *for*; a denylist is a statement about what must never happen. If
//! the two disagree, the safety statement is the one that has to hold --
//! otherwise a worker could grant itself a capability the operator forbade
//! process-wide, and the global blacklist would be advisory.
//!
//! Policy is enforced in the registry, not in the prompt. A denied tool is not
//! advertised to the model at all, and calling it anyway is refused in Rust.

use std::collections::BTreeSet;

use crate::config::{ToolsConfig, WorkerConfig};

/// An allow/deny decision over tool names.
///
/// Patterns are exact names, or a `*` suffix for a prefix match. The suffix
/// form exists for MCP tools, which arrive namespaced as `server__tool` and are
/// discovered at runtime -- there is no way to enumerate them in config ahead
/// of time, so `github__*` has to be expressible.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolPolicy {
    /// Empty means "everything not denied".
    allowed: BTreeSet<String>,
    denied: BTreeSet<String>,
}

impl ToolPolicy {
    /// Allow everything. The default for a process with no policy configured.
    pub fn allow_all() -> Self {
        Self::default()
    }

    pub fn new<S: AsRef<str>>(allowed: &[S], denied: &[S]) -> Self {
        Self {
            allowed: normalize(allowed),
            denied: normalize(denied),
        }
    }

    /// The process-wide policy from `[tools]`.
    pub fn global(config: &ToolsConfig) -> Self {
        Self::new(&config.allowed, &config.denied)
    }

    /// Narrow this policy for one worker.
    ///
    /// Narrowing only: a worker's allowlist is intersected with the global one
    /// and its denylist is unioned, so no worker configuration can widen what
    /// the process permits.
    pub fn for_worker(&self, worker: &WorkerConfig) -> Self {
        let worker_allowed = normalize(&worker.allow_tools);

        let allowed = if worker_allowed.is_empty() {
            self.allowed.clone()
        } else if self.allowed.is_empty() {
            worker_allowed
        } else {
            // Intersection by *effect*, not by string equality: a global
            // `github__*` and a worker `github__issues` should leave the
            // worker with `github__issues`, not with nothing.
            worker_allowed
                .into_iter()
                .filter(|name| matches_any(&self.allowed, name))
                .collect()
        };

        let mut denied = self.denied.clone();
        denied.extend(normalize(&worker.deny_tools));

        Self { allowed, denied }
    }

    /// Whether `name` may be advertised and called.
    pub fn permits(&self, name: &str) -> bool {
        if matches_any(&self.denied, name) {
            return false;
        }
        self.allowed.is_empty() || matches_any(&self.allowed, name)
    }

    /// Whether this policy restricts anything at all.
    pub fn is_unrestricted(&self) -> bool {
        self.allowed.is_empty() && self.denied.is_empty()
    }

    /// Explain a refusal in terms the model can act on.
    ///
    /// The model sees this text as a tool result, so it says *what* to do
    /// instead ("use another tool") rather than merely that something failed.
    pub fn refusal(&self, name: &str) -> String {
        if matches_any(&self.denied, name) {
            format!("tool `{name}` is blocked by policy for this agent; use another approach")
        } else {
            format!(
                "tool `{name}` is outside this agent's permitted skill set; use another approach"
            )
        }
    }

    /// Both lists, for health and describe payloads.
    pub fn describe(&self) -> serde_json::Value {
        serde_json::json!({
            "allowed": self.allowed.iter().collect::<Vec<_>>(),
            "denied": self.denied.iter().collect::<Vec<_>>(),
        })
    }
}

fn normalize<S: AsRef<str>>(names: &[S]) -> BTreeSet<String> {
    names
        .iter()
        .map(|n| n.as_ref().trim().to_string())
        .filter(|n| !n.is_empty())
        .collect()
}

fn matches_any(patterns: &BTreeSet<String>, name: &str) -> bool {
    patterns.iter().any(|pattern| matches(pattern, name))
}

fn matches(pattern: &str, name: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => pattern == name,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(allow: &[&str], deny: &[&str]) -> WorkerConfig {
        serde_json::from_value(serde_json::json!({
            "name": "w",
            "allow_tools": allow,
            "deny_tools": deny,
        }))
        .expect("valid worker config")
    }

    #[test]
    fn an_empty_policy_permits_everything() {
        let policy = ToolPolicy::allow_all();
        assert!(policy.permits("sql_query"));
        assert!(policy.permits("anything_at_all"));
        assert!(policy.is_unrestricted());
    }

    #[test]
    fn a_denied_tool_is_refused() {
        let policy = ToolPolicy::new::<&str>(&[], &["sql_query"]);
        assert!(!policy.permits("sql_query"));
        assert!(policy.permits("file_access"));
    }

    #[test]
    fn a_non_empty_allowlist_excludes_everything_else() {
        let policy = ToolPolicy::new(&["file_access", "http_request"], &[]);
        assert!(policy.permits("file_access"));
        assert!(!policy.permits("sql_query"));
    }

    #[test]
    fn deny_beats_allow() {
        // The safety statement has to win, or a blacklist is advisory.
        let policy = ToolPolicy::new(&["sql_query", "file_access"], &["sql_query"]);
        assert!(!policy.permits("sql_query"));
        assert!(policy.permits("file_access"));
    }

    #[test]
    fn a_star_suffix_matches_a_namespace() {
        // MCP tools are discovered at runtime as `server__tool`; they cannot be
        // enumerated in config ahead of time.
        let policy = ToolPolicy::new::<&str>(&[], &["github__*"]);
        assert!(!policy.permits("github__create_issue"));
        assert!(!policy.permits("github__"));
        assert!(policy.permits("gitlab__create_issue"));
    }

    #[test]
    fn a_bare_star_matches_everything() {
        let deny_all = ToolPolicy::new::<&str>(&[], &["*"]);
        assert!(!deny_all.permits("file_access"));

        let allow_all = ToolPolicy::new::<&str>(&["*"], &[]);
        assert!(allow_all.permits("file_access"));
    }

    #[test]
    fn a_worker_can_narrow_the_global_policy() {
        let global = ToolPolicy::new::<&str>(&[], &["sql_query"]);
        let scoped = global.for_worker(&worker(&[], &["kafka_publish"]));

        assert!(!scoped.permits("sql_query"), "global denial still applies");
        assert!(!scoped.permits("kafka_publish"), "worker denial applies");
        assert!(scoped.permits("file_access"));
    }

    #[test]
    fn a_worker_cannot_widen_the_global_denylist() {
        // This is the whole point of the blacklist: a compromised or careless
        // worker definition must not be able to re-enable a forbidden tool.
        let global = ToolPolicy::new::<&str>(&[], &["sql_query"]);
        let scoped = global.for_worker(&worker(&["sql_query"], &[]));
        assert!(!scoped.permits("sql_query"));
    }

    #[test]
    fn a_worker_allowlist_intersects_the_global_one() {
        let global = ToolPolicy::new(&["file_access", "http_request"], &[]);
        let scoped = global.for_worker(&worker(&["file_access", "kafka_publish"], &[]));

        assert!(scoped.permits("file_access"), "permitted by both");
        assert!(
            !scoped.permits("kafka_publish"),
            "the worker cannot grant itself what the process withheld"
        );
        assert!(
            !scoped.permits("http_request"),
            "the worker narrowed itself to file_access"
        );
    }

    #[test]
    fn intersection_understands_wildcards() {
        // A global namespace grant plus a worker picking one tool from it.
        let global = ToolPolicy::new(&["github__*"], &[]);
        let scoped = global.for_worker(&worker(&["github__list_issues"], &[]));

        assert!(scoped.permits("github__list_issues"));
        assert!(!scoped.permits("github__delete_repo"));
        assert!(!scoped.permits("file_access"));
    }

    #[test]
    fn a_worker_inherits_the_global_allowlist_when_it_declares_none() {
        let global = ToolPolicy::new(&["file_access"], &[]);
        let scoped = global.for_worker(&worker(&[], &[]));
        assert!(scoped.permits("file_access"));
        assert!(!scoped.permits("sql_query"));
    }

    #[test]
    fn refusals_tell_the_model_what_to_do_next() {
        let policy = ToolPolicy::new(&["file_access"], &["sql_query"]);

        let blocked = policy.refusal("sql_query");
        assert!(blocked.contains("blocked by policy"), "{blocked}");
        assert!(blocked.contains("another approach"), "{blocked}");

        let unlisted = policy.refusal("http_request");
        assert!(unlisted.contains("skill set"), "{unlisted}");
    }

    #[test]
    fn blank_entries_are_ignored() {
        // TOML lists edited by hand collect empty strings; an empty pattern
        // would otherwise match nothing and quietly look like a working rule.
        let policy = ToolPolicy::new(&["", "  ", "file_access"], &[""]);
        assert!(policy.permits("file_access"));
        assert!(!policy.permits("sql_query"));
    }

    #[test]
    fn the_policy_is_reportable() {
        let policy = ToolPolicy::new(&["file_access"], &["sql_query"]);
        let described = policy.describe();
        assert_eq!(described["allowed"][0], "file_access");
        assert_eq!(described["denied"][0], "sql_query");
    }

    #[test]
    fn the_global_policy_comes_from_the_tools_block() {
        let tools = ToolsConfig {
            denied: vec!["sql_query".into()],
            allowed: vec!["file_access".into(), "sql_query".into()],
            ..Default::default()
        };

        let policy = ToolPolicy::global(&tools);
        assert!(policy.permits("file_access"));
        assert!(!policy.permits("sql_query"));
    }
}
