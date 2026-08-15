//! Agent instance identity.
//!
//! Every running agent gets an id at startup so that a fleet of instances --
//! several workers inside one container, several containers behind one topic --
//! can be told apart in logs, heartbeats, and team messages.
//!
//! The id is generated without a random-number dependency. Three sources are
//! mixed so that neither a clock reset nor a forked process can collide:
//!
//!   * wall-clock nanoseconds (monotone across restarts on the same host),
//!   * the process id (distinguishes forks that start in the same nanosecond),
//!   * per-process hasher entropy from `RandomState`, which the standard
//!     library seeds from the OS (distinguishes hosts and containers).
//!
//! An operator can always pin the id via configuration; generation is only the
//! fallback for the common case where nobody wants to invent names by hand.

use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Monotone within a process, so two ids minted in the same nanosecond differ.
static SEQUENCE: AtomicU64 = AtomicU64::new(0);

/// A unique identifier for one running agent instance.
///
/// Cheap to clone (`Arc<str>`): it is attached to every heartbeat, every team
/// message, and every log span, so cloning must not mean allocating.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InstanceId(Arc<str>);

impl InstanceId {
    /// Mint a new id namespaced by `prefix` (usually the service or worker name).
    pub fn generate(prefix: &str) -> Self {
        let prefix = sanitize(prefix);
        Self(Arc::from(format!("{prefix}-{}", token()).as_str()))
    }

    /// Adopt an operator-supplied id verbatim.
    ///
    /// Kept separate from [`InstanceId::generate`] so that a pinned id is never
    /// silently decorated with entropy the operator did not ask for.
    pub fn pinned(id: impl AsRef<str>) -> Self {
        Self(Arc::from(id.as_ref()))
    }

    /// Use the configured id when present, otherwise mint one.
    pub fn from_config(configured: Option<&String>, prefix: &str) -> Self {
        match configured.map(|s| s.trim()).filter(|s| !s.is_empty()) {
            Some(id) => Self::pinned(id),
            None => Self::generate(prefix),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Trailing entropy only -- short enough for a log prefix, still unique
    /// within a single deployment.
    pub fn short(&self) -> &str {
        match self.0.rsplit_once('-') {
            Some((_, tail)) => tail,
            None => &self.0,
        }
    }

    /// Derive a child id for a worker owned by this instance.
    ///
    /// Deriving rather than minting keeps the parent visible in the child's
    /// name, so a worker id alone identifies the container it runs in.
    pub fn child(&self, name: &str) -> Self {
        Self(Arc::from(format!("{}.{}", self.0, sanitize(name)).as_str()))
    }
}

impl std::fmt::Display for InstanceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl serde::Serialize for InstanceId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for InstanceId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::pinned(raw))
    }
}

/// Keep ids safe for topic names, log fields, and URL path segments.
fn sanitize(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-').to_string();
    if trimmed.is_empty() {
        "agent".to_string()
    } else {
        trimmed
    }
}

/// 13 characters of base36 entropy: time, pid, per-process seed, sequence.
fn token() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);

    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);

    // `RandomState` is seeded by the standard library from OS entropy once per
    // process, which is exactly the per-host/per-container uniqueness we need
    // without taking a dependency on a random-number generator.
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(nanos);
    hasher.write_u64(sequence);
    hasher.write_u32(std::process::id());
    let entropy = hasher.finish();

    // Time first so ids from one host sort roughly by start order, which makes
    // a log scan across a rollout readable.
    format!("{}{}", base36(nanos & 0xffff_ffff, 7), base36(entropy, 6))
}

fn base36(mut value: u64, width: usize) -> String {
    const ALPHABET: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut out = vec![b'0'; width];
    for slot in out.iter_mut().rev() {
        *slot = ALPHABET[(value % 36) as usize];
        value /= 36;
    }
    String::from_utf8(out).expect("base36 alphabet is ascii")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn generated_ids_are_unique() {
        // Collisions would make two workers indistinguishable in the roster,
        // which silently breaks directed team messages.
        let ids: HashSet<String> = (0..10_000)
            .map(|_| InstanceId::generate("minion").as_str().to_string())
            .collect();
        assert_eq!(ids.len(), 10_000, "ids must not collide");
    }

    #[test]
    fn generated_ids_carry_the_prefix() {
        let id = InstanceId::generate("minion");
        assert!(
            id.as_str().starts_with("minion-"),
            "prefix must be visible: {id}"
        );
    }

    #[test]
    fn generated_ids_have_a_stable_shape() {
        let id = InstanceId::generate("minion");
        // prefix + '-' + 13 chars of base36.
        assert_eq!(id.as_str().len(), "minion-".len() + 13);
        assert!(
            id.short().chars().all(|c| c.is_ascii_alphanumeric()),
            "the short form goes into log fields and topic names: {}",
            id.short()
        );
        assert_eq!(id.short().len(), 13);
    }

    #[test]
    fn unsafe_prefix_characters_are_replaced() {
        // Prefixes come from config, and ids end up in URLs and topic names.
        let id = InstanceId::generate("My Agent/v2");
        let prefix = id.as_str().rsplit_once('-').unwrap().0;
        assert_eq!(prefix, "my-agent-v2");
    }

    #[test]
    fn an_empty_prefix_still_yields_a_usable_id() {
        let id = InstanceId::generate("   ");
        assert!(id.as_str().starts_with("agent-"), "{id}");
    }

    #[test]
    fn a_configured_id_is_used_verbatim() {
        // Operators pin ids to match external inventories; decorating them
        // would break that correlation.
        let configured = "prod-agent-7".to_string();
        let id = InstanceId::from_config(Some(&configured), "minion");
        assert_eq!(id.as_str(), "prod-agent-7");
    }

    #[test]
    fn a_blank_configured_id_falls_back_to_generation() {
        let blank = "   ".to_string();
        let id = InstanceId::from_config(Some(&blank), "minion");
        assert!(id.as_str().starts_with("minion-"), "{id}");
        assert!(InstanceId::from_config(None, "minion").as_str().len() > 7);
    }

    #[test]
    fn child_ids_keep_the_parent_visible() {
        // A worker id alone has to identify the container it runs in.
        let parent = InstanceId::pinned("minion-abc123");
        let child = parent.child("Researcher");
        assert_eq!(child.as_str(), "minion-abc123.researcher");
        assert_ne!(child, parent);
    }

    #[test]
    fn ids_round_trip_through_serde() {
        let id = InstanceId::generate("minion");
        let json = serde_json::to_string(&id).expect("serializes");
        assert_eq!(json, format!("\"{id}\""));
        let back: InstanceId = serde_json::from_str(&json).expect("deserializes");
        assert_eq!(back, id);
    }
}
