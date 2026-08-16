//! Typed, layered configuration.
//!
//! Layering order (lowest precedence first):
//!   1. Hard-coded defaults ([`Config::default`]).
//!   2. `minion.toml`, if present next to the binary.
//!   3. Environment variables prefixed `MINION_`, where `__` denotes nesting
//!      (e.g. `MINION_KAFKA__BROKERS=localhost:9092`).
//!
//! `.env` is loaded by `main` before this runs, so dotenv values simply appear
//! as ordinary environment variables.
//!
//! Everything is plain `serde`, which keeps the whole surface unit-testable:
//! tests build a [`Figment`] by hand instead of mutating process environment.

use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use serde::{Deserialize, Serialize};

use crate::error::{MinionError, Result};

/// Which wire protocol to speak to the model provider.
///
/// DeepSeek, vLLM, Ollama, Together, Groq and friends are all OpenAI
/// chat-completions compatible, so they share one variant and differ only by
/// `base_url`. That keeps the runtime genuinely provider-agnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Provider {
    /// OpenAI chat-completions wire format (also DeepSeek, vLLM, Ollama, ...).
    ///
    /// Aliased because `open_ai` is what `snake_case` produces but `openai` is
    /// what an operator writes; silently rejecting the natural spelling would
    /// fail a deploy over a underscore.
    #[default]
    #[serde(alias = "openai", alias = "chat_completions")]
    OpenAi,
    /// OpenAI *Responses* API (stateful, reasoning-item aware).
    #[serde(alias = "openai_responses", alias = "responses")]
    OpenAiResponses,
}

/// LLM engine settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmConfig {
    /// Wire protocol to use.
    #[serde(default)]
    pub provider: Provider,

    /// API key. Read from `MINION_LLM__API_KEY`, or `OPENAI_API_KEY` as a
    /// fallback (wired up in [`Config::figment`]).
    #[serde(default)]
    pub api_key: String,

    /// Provider base URL. Override for DeepSeek (`https://api.deepseek.com/v1`),
    /// vLLM (`http://vllm:8000/v1`), or any OpenAI-compatible gateway.
    #[serde(default = "defaults::base_url")]
    pub base_url: String,

    /// Model used for complex reasoning and tool orchestration.
    #[serde(default = "defaults::primary_model")]
    pub primary_model: String,

    /// Cheaper/faster model. Used when a task is flagged simple, and as the
    /// automatic fallback when the primary model errors.
    #[serde(default = "defaults::fast_model")]
    pub fast_model: String,

    /// Hard ceiling on ReAct iterations. Prevents a model that keeps calling
    /// tools from looping forever (and burning tokens) without terminating.
    #[serde(default = "defaults::max_turns")]
    pub max_turns: usize,

    /// Sampling temperature.
    #[serde(default = "defaults::temperature")]
    pub temperature: f64,

    /// Optional per-response token cap.
    #[serde(default)]
    pub max_tokens: Option<u64>,

    /// System preamble prepended to every run.
    #[serde(default = "defaults::system_prompt")]
    pub system_prompt: String,

    /// If true, a primary-model failure is retried once on `fast_model`.
    #[serde(default = "defaults::bool_true")]
    pub fallback_enabled: bool,
}

/// Kafka connectivity and topic routing.
///
/// `Debug` and `Serialize` are implemented by hand rather than derived, so that
/// broker credentials in [`KafkaConfig::extra`] cannot reach a log line, a
/// config dump, or a console payload. See [`KafkaConfig::redacted_extra`].
#[derive(Clone, Serialize, Deserialize)]
pub struct KafkaConfig {
    /// `bootstrap.servers` value.
    #[serde(default = "defaults::brokers")]
    pub brokers: String,
    /// Topic the consumer trigger subscribes to.
    #[serde(default = "defaults::input_topic")]
    pub input_topic: String,
    /// Topic agent results are published to.
    #[serde(default = "defaults::output_topic")]
    pub output_topic: String,
    /// Topic heartbeats are published to (when heartbeat publishing is on).
    #[serde(default = "defaults::monitor_topic")]
    pub monitor_topic: String,
    /// Consumer group id.
    #[serde(default = "defaults::group_id")]
    pub group_id: String,
    /// Whether the consumer trigger should run.
    #[serde(default)]
    pub enabled: bool,
    /// Publish heartbeats to `monitor_topic` in addition to logging them.
    #[serde(default)]
    pub publish_heartbeat: bool,
    /// Topics the *model* may publish to via the `kafka_publish` tool.
    ///
    /// Empty means any topic, which is the historical behaviour. The topic name
    /// on that tool arrives from the model, which means it arrives from the
    /// prompt, which means it can arrive from whatever produced the prompt --
    /// so a deployment on a shared bus should name the topics explicitly.
    #[serde(default)]
    pub tool_allowed_topics: Vec<String>,

    /// Extra librdkafka properties passed through verbatim.
    ///
    /// This is where both the F1 density properties and the `SASL_SSL`
    /// credentials for a managed broker go. Serialized through
    /// [`KafkaConfig::redacted_extra`], so a rendered config never carries a
    /// password even if a future caller renders one.
    #[serde(default, serialize_with = "serialize_redacted")]
    pub extra: std::collections::BTreeMap<String, String>,
}

/// Serialize `extra` with credential values replaced.
fn serialize_redacted<S>(
    extra: &std::collections::BTreeMap<String, String>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(Some(extra.len()))?;
    for (key, value) in extra {
        if KafkaConfig::is_secret_property(key) {
            map.serialize_entry(key, "[redacted]")?;
        } else {
            map.serialize_entry(key, value)?;
        }
    }
    map.end()
}

impl std::fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("brokers", &self.brokers)
            .field("input_topic", &self.input_topic)
            .field("output_topic", &self.output_topic)
            .field("monitor_topic", &self.monitor_topic)
            .field("group_id", &self.group_id)
            .field("enabled", &self.enabled)
            .field("publish_heartbeat", &self.publish_heartbeat)
            .field("tool_allowed_topics", &self.tool_allowed_topics)
            .field("extra", &self.redacted_extra())
            .finish()
    }
}

impl KafkaConfig {
    /// Property names whose values must never be rendered.
    ///
    /// F18 puts broker credentials in `extra`. `minion check` does not print it
    /// today, so nothing leaks *now* -- but the guard rail belongs in the same
    /// change as the credentials, not in the incident review after a
    /// `{config:?}` line, a config-dump endpoint or a console payload learns to
    /// include it.
    const SECRET_PROPERTIES: &'static [&'static str] = &[
        "sasl.password",
        "sasl.username",
        "sasl.oauthbearer.client.secret",
        "ssl.key.password",
        "ssl.keystore.password",
        "ssl.truststore.password",
    ];

    /// Whether a librdkafka property name carries a secret.
    pub fn is_secret_property(key: &str) -> bool {
        let key = key.to_ascii_lowercase();
        Self::SECRET_PROPERTIES.contains(&key.as_str())
            || key.contains("password")
            || key.contains("secret")
    }

    /// `extra`, with every credential value replaced by a fixed marker.
    ///
    /// The *keys* survive on purpose: "is `sasl.password` set at all" is the
    /// first question asked when a broker refuses a connection, and answering
    /// it should not require the value.
    pub fn redacted_extra(&self) -> std::collections::BTreeMap<String, String> {
        self.extra
            .iter()
            .map(|(key, value)| {
                if Self::is_secret_property(key) {
                    (key.clone(), "[redacted]".to_string())
                } else {
                    (key.clone(), value.clone())
                }
            })
            .collect()
    }
}

/// HTTP surfaces: the `/execute` trigger API and the health/metrics server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    /// Bind address for the trigger API (`POST /execute`).
    #[serde(default = "defaults::api_bind")]
    pub api_bind: String,
    /// Bind address for the health server (`/healthz`, `/readyz`).
    ///
    /// Kept on a separate port so the liveness surface can stay open to the
    /// orchestrator while the API port is firewalled or saturated.
    #[serde(default = "defaults::health_bind")]
    pub health_bind: String,
    /// Whether the trigger API should run.
    #[serde(default)]
    pub enabled: bool,
}

/// Cron trigger settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronConfig {
    /// Whether the scheduler should run.
    #[serde(default)]
    pub enabled: bool,
    /// 6-field cron expression (`sec min hour day month dayofweek`).
    #[serde(default = "defaults::cron_schedule")]
    pub schedule: String,
    /// Prompt executed on each tick.
    #[serde(default = "defaults::cron_prompt")]
    pub prompt: String,
    /// Which worker runs the scheduled task: a name, `role:<role>`, or nothing
    /// for whichever worker is least busy.
    #[serde(default)]
    pub worker: Option<String>,
}

/// Guard rails for the built-in tools.
///
/// These are enforced in Rust *before* a tool touches the outside world. The
/// model cannot talk its way past them, which is the entire point.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolsConfig {
    /// Filesystem sandbox root. `file_access` cannot escape this directory.
    #[serde(default = "defaults::file_root")]
    pub file_root: String,
    /// Whether `file_access` may write. Read-only by default.
    #[serde(default)]
    pub file_write_enabled: bool,
    /// Max bytes `file_access` will read or write in one call.
    #[serde(default = "defaults::max_file_bytes")]
    pub max_file_bytes: usize,
    /// If non-empty, `http_request` may only reach these hosts.
    #[serde(default)]
    pub http_allowed_hosts: Vec<String>,
    /// Timeout applied to `http_request`.
    #[serde(default = "defaults::http_timeout_secs")]
    pub http_timeout_secs: u64,
    /// Database URL for `sql_query`. Empty disables the tool.
    #[serde(default)]
    pub database_url: String,
    /// Row cap applied to every `sql_query` result set.
    #[serde(default = "defaults::sql_max_rows")]
    pub sql_max_rows: usize,

    /// Connections the `sql_query` pool may open.
    ///
    /// F9: this was hardcoded at 5, which is a per-process number multiplied by
    /// however many minions a node packs -- the whole point of the density
    /// work. Sixty instances would open 300 connections to a Postgres whose
    /// default `max_connections` is 100, so density would be capped by the
    /// database rather than by the agent. Default 2: an agent issues one query
    /// at a time per run, and runs are bounded by `max_concurrent_runs`.
    #[serde(default = "defaults::database_max_connections")]
    pub database_max_connections: u32,

    /// Seconds an idle pooled connection is kept before it is closed.
    ///
    /// So a mostly-idle instance releases its share rather than holding it for
    /// the life of the process.
    #[serde(default = "defaults::database_idle_timeout_secs")]
    pub database_idle_timeout_secs: u64,
    /// External MCP servers to connect to at startup.
    #[serde(default)]
    pub mcp_servers: Vec<McpServerConfig>,

    /// Tools no worker may ever call, whatever else is configured.
    ///
    /// A blacklist is enforced in the registry rather than the prompt, and it
    /// is applied *after* every allowlist, so denying a tool here cannot be
    /// undone by a worker granting it to itself.
    #[serde(default)]
    pub denied: Vec<String>,

    /// If non-empty, the only tools available process-wide.
    #[serde(default)]
    pub allowed: Vec<String>,
}

/// Where the skill library lives.
///
/// Skills are procedures, not permissions: they tell a model *how* this
/// operator wants a class of work done, and the model picks the ones that fit
/// the task at run time. See [`crate::skills`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillsConfig {
    /// Whether skills are offered at all. Off means no catalogue in the prompt
    /// and no `skill` tool -- an agent that has never heard of them.
    #[serde(default = "defaults::bool_true")]
    pub enabled: bool,

    /// Directories to scan, most specific first. A skill is either
    /// `<dir>/<name>/SKILL.md` or `<dir>/<name>.md`; the first directory to
    /// define a name wins, so a project skill can shadow a shared one.
    #[serde(default = "defaults::skill_dirs")]
    pub dirs: Vec<String>,

    /// Ceiling on one skill's instruction body. A loaded skill is re-sent every
    /// turn, so an oversized runbook is truncated rather than allowed to eat
    /// the context window.
    #[serde(default = "defaults::max_skill_bytes")]
    pub max_skill_bytes: usize,

    /// Whether `/<name>` in a prompt invokes that skill, Claude Code style.
    ///
    /// On by default: an operator who names the procedure has chosen it, and
    /// resolving it here saves the turn the model would spend deciding. Turn it
    /// off where prompts arrive from a source in which a leading slash is
    /// ordinary text; the `skill` tool is unaffected either way.
    #[serde(default = "defaults::bool_true")]
    pub slash_commands: bool,
}

/// How to reach one MCP server.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum McpServerConfig {
    /// Spawn a child process and speak MCP over its stdio.
    Stdio {
        /// Logical name; prefixes the tools it exposes (`name__tool`).
        name: String,
        command: String,
        #[serde(default)]
        args: Vec<String>,
    },
    /// Connect to a streamable-HTTP MCP endpoint.
    Http {
        name: String,
        url: String,
        #[serde(default)]
        bearer_token: Option<String>,
    },
}

impl McpServerConfig {
    /// Logical server name, used to namespace the tools it exposes.
    pub fn name(&self) -> &str {
        match self {
            Self::Stdio { name, .. } | Self::Http { name, .. } => name,
        }
    }
}

/// Where a finished run's envelope is published.
///
/// F21. Before this existed the answer was "Kafka, or nowhere", and the
/// development stack always supplied a broker -- so nobody noticed that a
/// cron-triggered agent with no broker produced work whose only record was a
/// log line. Making Kafka opt-in (F19) turns that from a latent gap into a
/// default one, which is why the sink and the feature ship together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum EventSink {
    /// One JSON line per envelope on stdout. Correct for a container: the
    /// orchestrator is already collecting it.
    #[default]
    Stdout,
    /// A Kafka topic. Requires a binary built with `--features kafka`.
    Kafka,
    /// Discard. A stated choice rather than an accident.
    None,
}

/// Observability settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservabilityConfig {
    /// `tracing-subscriber` filter directive.
    #[serde(default = "defaults::log_filter")]
    pub log_filter: String,
    /// Emit newline-delimited JSON logs (production) vs. pretty text (dev).
    #[serde(default = "defaults::bool_true")]
    pub json_logs: bool,
    /// Heartbeat period in seconds.
    #[serde(default = "defaults::heartbeat_secs")]
    pub heartbeat_secs: u64,
    /// Seconds to let in-flight work finish after SIGTERM before forcing exit.
    #[serde(default = "defaults::shutdown_grace_secs")]
    pub shutdown_grace_secs: u64,
    /// Serve the live debug console (`GET /console`) from the trigger API, and
    /// publish per-run trace events to it.
    ///
    /// On by default because an agent whose reasoning cannot be watched is an
    /// agent that cannot be debugged; turn it off where the API port is exposed
    /// to anything untrusted, since the stream carries prompts and tool output
    /// verbatim.
    #[serde(default = "defaults::bool_true")]
    pub console_enabled: bool,
    /// Trace events retained for replay, so a console that connects mid-run
    /// still sees how the run got here. Values below 1 are clamped up.
    #[serde(default = "defaults::trace_buffer")]
    pub trace_buffer: usize,

    /// Bytes of any one trace payload retained (a rendered request, a
    /// completion, a tool result).
    ///
    /// F10 made this configurable because it decides the ring's worst case:
    /// `trace_buffer * trace_detail_bytes`. The default pair is 100 x 2 KB, or
    /// ~200 KB; the old pair was 500 x 8 KB, and measured 3.6 MB resident.
    #[serde(default = "defaults::trace_detail_bytes")]
    pub trace_detail_bytes: usize,

    /// Where run envelopes and heartbeats are published. See [`EventSink`].
    #[serde(default)]
    pub sink: EventSink,

    /// Render trace payloads even when no console is connected.
    ///
    /// **Off by default, and that is the point (F3).** Rendering the
    /// conversation to JSON every turn cost 15% of every run's CPU and 3.6 MB
    /// of RSS in the shipped configuration, for a stream that in almost every
    /// deployment has no readers. With this off, an event published while
    /// nobody was streaming is retained with its summary but without its body.
    ///
    /// The consequence worth knowing before turning it on or leaving it off:
    /// `GET /console/log` is a *pull* surface, so it shows summaries for
    /// anything that happened before someone attached to `GET /console/events`.
    /// Opening the console page attaches that stream, so the interactive path
    /// is unaffected. Turn this on when you want `curl /console/log` to carry
    /// full bodies for runs nobody was watching -- and accept the CPU for it.
    #[serde(default)]
    pub trace_detail_always: bool,
}

/// What a model is *good at*, used to route work to the right endpoint.
///
/// Deliberately an open set rather than a closed enum: deployments invent roles
/// ("triage", "sql", "vision") faster than this crate could enumerate them, and
/// an unknown role in configuration should be a routing decision, not a parse
/// error.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct ModelRole(String);

// Deserialization normalizes, so `"Coding"` in a hand-written TOML file and
// `"coding"` in an env var address the same model rather than two.
impl<'de> Deserialize<'de> for ModelRole {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Ok(Self::new(String::deserialize(deserializer)?))
    }
}

impl ModelRole {
    /// Fallback role, used whenever a worker names no role of its own.
    pub const DEFAULT: &'static str = "default";
    /// Cheap/fast model, also used as the automatic fallback.
    pub const FAST: &'static str = "fast";
    /// Multi-step decomposition and tool orchestration.
    pub const PLANNING: &'static str = "planning";
    /// Code reading and writing.
    pub const CODING: &'static str = "coding";
    /// Condensing long transcripts and documents.
    pub const SUMMARY: &'static str = "summary";

    /// Normalize case and surrounding space so `"Coding"` and `"coding "`
    /// address the same model.
    pub fn new(raw: impl AsRef<str>) -> Self {
        Self(raw.as_ref().trim().to_ascii_lowercase())
    }

    pub fn default_role() -> Self {
        Self::new(Self::DEFAULT)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ModelRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for ModelRole {
    fn from(raw: &str) -> Self {
        Self::new(raw)
    }
}

/// One named model endpoint.
///
/// Each entry carries its own transport (`base_url`), its own credential, and
/// its own model id, so a deployment can mix a local vLLM for summarization
/// with a hosted frontier model for planning. Anything left unset falls back to
/// the top-level `[llm]` block, which keeps single-model deployments a
/// three-line configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModelConfig {
    /// Logical name, referenced by workers and used in logs.
    pub name: String,

    /// Model id sent to the provider (`gpt-5.2`, `deepseek-chat`, ...).
    pub model: String,

    /// Wire protocol. Inherited from `[llm]` when omitted.
    #[serde(default)]
    pub provider: Option<Provider>,

    /// Endpoint. Inherited from `llm.base_url` when omitted.
    #[serde(default)]
    pub base_url: Option<String>,

    /// Credential. Inherited from `llm.api_key` when omitted, so a fleet
    /// sharing one gateway key configures it once.
    #[serde(default)]
    pub api_key: Option<String>,

    /// What this model is good at. A model may serve several roles.
    #[serde(default)]
    pub roles: Vec<ModelRole>,

    /// Free text shown in `minion check` and in the team roster. Written for a
    /// human choosing a model, and for an operator auditing routing.
    #[serde(default)]
    pub description: String,

    #[serde(default)]
    pub temperature: Option<f64>,

    #[serde(default)]
    pub max_tokens: Option<u64>,

    /// Name of another configured model to fall back to when this one errors.
    #[serde(default)]
    pub fallback: Option<String>,
}

impl ModelConfig {
    /// Whether this model advertises `role`.
    pub fn serves(&self, role: &ModelRole) -> bool {
        self.roles.contains(role)
    }

    /// Resolve inherited fields against the top-level `[llm]` block.
    pub fn resolved(&self, llm: &LlmConfig) -> ResolvedModel {
        ResolvedModel {
            name: self.name.clone(),
            model: self.model.clone(),
            provider: self.provider.unwrap_or(llm.provider),
            base_url: self
                .base_url
                .clone()
                .unwrap_or_else(|| llm.base_url.clone()),
            api_key: self.api_key.clone().unwrap_or_else(|| llm.api_key.clone()),
            temperature: self.temperature.or(Some(llm.temperature)),
            max_tokens: self.max_tokens.or(llm.max_tokens),
        }
    }
}

/// A [`ModelConfig`] with every inherited field filled in.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedModel {
    pub name: String,
    pub model: String,
    pub provider: Provider,
    pub base_url: String,
    pub api_key: String,
    pub temperature: Option<f64>,
    pub max_tokens: Option<u64>,
}

/// Process sizing and the hard memory bounds that keep a long-lived agent flat.
///
/// Every field here exists because something in an agent runtime grows without
/// one: conversation history grows per turn, tool output grows per call, the
/// transcript grows per run, and detached background runs grow per request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    /// Tokio worker threads. `0` means "one per core, capped at 4" -- the cap
    /// matters because a container with a 1-core quota on a 64-core host would
    /// otherwise spawn 64 threads and 64 stacks for no throughput at all.
    #[serde(default)]
    pub worker_threads: usize,

    /// Ceiling on tokio's blocking pool.
    #[serde(default = "defaults::max_blocking_threads")]
    pub max_blocking_threads: usize,

    /// Maximum agent runs executing at once, across every worker. This is what
    /// bounds peak memory: each in-flight run holds a conversation history.
    #[serde(default = "defaults::max_concurrent_runs")]
    pub max_concurrent_runs: usize,

    /// Bounded per-worker task queue. Backpressure rather than an unbounded
    /// backlog: a queue that grows without limit is a memory leak with a
    /// friendly name.
    #[serde(default = "defaults::queue_capacity")]
    pub queue_capacity: usize,

    /// Maximum messages retained in a run's conversation history. Older turns
    /// are compacted away once this is exceeded.
    #[serde(default = "defaults::max_history_messages")]
    pub max_history_messages: usize,

    /// Maximum bytes of any single tool result fed back to the model. A tool
    /// that returns a 200 MB file must not put 200 MB into the history.
    #[serde(default = "defaults::max_tool_result_bytes")]
    pub max_tool_result_bytes: usize,

    /// Maximum tool invocations retained in the run transcript.
    #[serde(default = "defaults::max_transcript_calls")]
    pub max_transcript_calls: usize,
}

impl RuntimeConfig {
    /// Worker-thread count actually used, resolving `0` to a capped default.
    pub fn effective_worker_threads(&self) -> usize {
        if self.worker_threads > 0 {
            return self.worker_threads;
        }
        std::thread::available_parallelism()
            .map(|n| n.get().min(4))
            .unwrap_or(1)
            .max(1)
    }
}

/// Timeouts, retries, and circuit breaking.
///
/// The failure this configuration exists to prevent is not an error -- errors
/// are reported and recovered from. It is an agent that is *stuck*: a tool call
/// that never returns, a provider socket that hangs open, a run that keeps
/// paying for turns long after it stopped making progress. Every one of those
/// is a liveness bug, so every one gets a deadline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResilienceConfig {
    /// Deadline for a single model completion.
    #[serde(default = "defaults::llm_timeout_secs")]
    pub llm_timeout_secs: u64,

    /// Extra attempts after the first for a *retryable* provider failure.
    #[serde(default = "defaults::llm_max_retries")]
    pub llm_max_retries: u32,

    /// Base backoff between provider attempts; doubles per attempt.
    #[serde(default = "defaults::llm_backoff_ms")]
    pub llm_backoff_ms: u64,

    /// Ceiling on the doubling, so a long outage does not turn into a
    /// multi-minute sleep inside a request.
    #[serde(default = "defaults::llm_backoff_max_ms")]
    pub llm_backoff_max_ms: u64,

    /// Deadline for a single tool invocation.
    #[serde(default = "defaults::tool_timeout_secs")]
    pub tool_timeout_secs: u64,

    /// Wall-clock deadline for one whole agent run. `0` disables it.
    #[serde(default = "defaults::run_timeout_secs")]
    pub run_timeout_secs: u64,

    /// Consecutive provider failures that trip the breaker. `0` disables it.
    #[serde(default = "defaults::breaker_threshold")]
    pub breaker_threshold: u32,

    /// How long the breaker stays open before probing the provider again.
    #[serde(default = "defaults::breaker_cooldown_secs")]
    pub breaker_cooldown_secs: u64,

    /// A worker whose current run has made no progress for this long is
    /// considered wedged and is cancelled. `0` disables the watchdog.
    #[serde(default = "defaults::stall_timeout_secs")]
    pub stall_timeout_secs: u64,
}

impl ResilienceConfig {
    pub fn llm_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.llm_timeout_secs)
    }

    pub fn tool_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.tool_timeout_secs)
    }

    /// `None` when the run deadline is disabled.
    pub fn run_timeout(&self) -> Option<std::time::Duration> {
        (self.run_timeout_secs > 0).then(|| std::time::Duration::from_secs(self.run_timeout_secs))
    }

    pub fn stall_timeout(&self) -> Option<std::time::Duration> {
        (self.stall_timeout_secs > 0)
            .then(|| std::time::Duration::from_secs(self.stall_timeout_secs))
    }
}

/// Inter-agent messaging.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamConfig {
    /// Whether workers can see and message each other.
    #[serde(default)]
    pub enabled: bool,

    /// Team name, reported in the roster and on heartbeats.
    #[serde(default = "defaults::team_name")]
    pub name: String,

    /// Bounded inbox per member. A member that never reads its mail drops the
    /// oldest message rather than growing forever.
    #[serde(default = "defaults::inbox_capacity")]
    pub inbox_capacity: usize,

    /// Maximum bytes in one message body.
    #[serde(default = "defaults::max_message_bytes")]
    pub max_message_bytes: usize,

    /// Roles permitted to delegate work to another member. Empty means every
    /// role may delegate.
    #[serde(default)]
    pub delegate_roles: Vec<String>,
}

impl TeamConfig {
    /// Whether `role` is allowed to hand work to another member.
    pub fn may_delegate(&self, role: &str) -> bool {
        self.delegate_roles.is_empty()
            || self
                .delegate_roles
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(role))
    }
}

/// One agent worker running inside this process.
///
/// Workers are the unit of *isolation*: each has its own filesystem scope, its
/// own toolbelt and skill scope, its own system prompt, and its own model
/// routing. That is what
/// makes several of them in one container useful rather than merely parallel --
/// a "researcher" that cannot write files and a "publisher" that can are
/// meaningfully different agents, not two copies of one.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WorkerConfig {
    /// Unique name within the process; also the id prefix and routing key.
    pub name: String,

    /// Team role (`leader`, `researcher`, `reviewer`, ...). Used for
    /// role-addressed messages and for delegation permissions.
    #[serde(default = "defaults::worker_role")]
    pub role: String,

    /// Identical copies to start. Replicas share the configuration and differ
    /// only by id, which is how a hot role gets more throughput.
    #[serde(default = "defaults::replicas")]
    pub replicas: usize,

    /// One line describing what this worker is for. Published in the team
    /// roster, so teammates can pick a recipient without hard-coded knowledge.
    #[serde(default)]
    pub description: String,

    /// Which skills from the library this worker may load, by name. Empty
    /// means all of them.
    ///
    /// This is a *scope*, not a list of labels: a researcher that may load
    /// `web-research` but not `release-publishing` cannot be talked into
    /// following the publishing procedure, because those instructions are
    /// never reachable from its `skill` tool. The resolved names are also what
    /// teammates see in the roster, so the advertisement and the capability
    /// cannot drift apart. See [`crate::skills`].
    #[serde(default)]
    pub skills: Vec<String>,

    /// System prompt override. Falls back to `llm.system_prompt`.
    #[serde(default)]
    pub system_prompt: Option<String>,

    /// Path to a file holding the system prompt. Wins over `system_prompt`
    /// when both are set, because a file is the more specific instruction.
    #[serde(default)]
    pub system_prompt_file: Option<String>,

    /// Filesystem scope for this worker's `file_access` tool. Falls back to
    /// `tools.file_root`.
    #[serde(default)]
    pub file_root: Option<String>,

    /// If non-empty, only these tools are visible to this worker.
    #[serde(default)]
    pub allow_tools: Vec<String>,

    /// Tools this worker may never call, on top of the global blacklist.
    #[serde(default)]
    pub deny_tools: Vec<String>,

    /// Named model to use. Wins over `model_role`.
    #[serde(default)]
    pub model: Option<String>,

    /// Model role to route through when no explicit model is named.
    #[serde(default)]
    pub model_role: Option<ModelRole>,

    #[serde(default)]
    pub max_turns: Option<usize>,

    #[serde(default)]
    pub temperature: Option<f64>,

    #[serde(default)]
    pub max_tokens: Option<u64>,

    /// Whether this worker accepts externally triggered tasks. A worker that
    /// only serves teammates sets this false and stays off the routing table.
    #[serde(default = "defaults::bool_true")]
    pub accepts_external: bool,
}

impl WorkerConfig {
    /// A worker equivalent to the top-level single-agent configuration.
    ///
    /// Synthesized when no `[[workers]]` are declared. `replicas` is taken from
    /// `runtime.max_concurrent_runs` rather than from [`defaults::replicas`],
    /// because **replicas are the unit of concurrency** and the two defaults
    /// used to contradict each other (F16): `max_concurrent_runs` defaulted to
    /// 4, which reads as "this process runs four agents at once", while the
    /// implicit worker defaulted to one replica -- and a worker runs one task
    /// at a time. The semaphore can only ever *reduce* concurrency; it cannot
    /// create any. Measured cost of the fix: ~250 KB per replica, for 6x the
    /// throughput the configuration already claimed to offer.
    pub fn implicit(service_name: &str, replicas: usize) -> Self {
        Self {
            name: service_name.to_string(),
            replicas: replicas.max(1),
            ..serde_json::from_value(serde_json::json!({
                "name": service_name,
                "model": serde_json::Value::Null,
            }))
            .expect("every remaining field has a serde default")
        }
    }

    /// Expand `replicas` into one concrete worker per copy.
    ///
    /// A single replica keeps the bare name so that routing, logs, and
    /// dashboards do not gain a `-1` suffix the operator never wrote.
    pub fn expand(&self) -> Vec<WorkerConfig> {
        if self.replicas <= 1 {
            return vec![self.clone()];
        }
        (1..=self.replicas)
            .map(|n| {
                let mut copy = self.clone();
                copy.name = format!("{}-{n}", self.name);
                copy.replicas = 1;
                copy
            })
            .collect()
    }

    /// Resolve the system prompt, reading `system_prompt_file` when set.
    ///
    /// A missing or unreadable prompt file is an error rather than a silent
    /// fallback: running an agent with the wrong instructions is worse than
    /// not starting it.
    pub fn resolve_system_prompt(&self, fallback: &str) -> Result<String> {
        if let Some(path) = self.system_prompt_file.as_deref().map(str::trim)
            && !path.is_empty()
        {
            return std::fs::read_to_string(path).map_err(|e| {
                MinionError::Config(format!(
                    "worker `{}`: cannot read system_prompt_file `{path}`: {e}",
                    self.name
                ))
            });
        }
        Ok(self
            .system_prompt
            .clone()
            .unwrap_or_else(|| fallback.to_string()))
    }
}

/// Root configuration object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Service name attached to logs and heartbeats.
    #[serde(default = "defaults::service_name")]
    pub service_name: String,

    /// Pin this instance's id instead of generating one at startup.
    ///
    /// Generation is the right default -- ids must be unique across a fleet
    /// nobody wants to hand-name -- but an operator matching an external
    /// inventory needs the escape hatch.
    #[serde(default)]
    pub instance_id: Option<String>,

    pub llm: LlmConfig,

    /// Named model endpoints, routable by role.
    #[serde(default)]
    pub models: Vec<ModelConfig>,

    /// Agent workers to run in this process.
    #[serde(default)]
    pub workers: Vec<WorkerConfig>,

    #[serde(default)]
    pub runtime: RuntimeConfig,

    #[serde(default)]
    pub resilience: ResilienceConfig,

    #[serde(default)]
    pub team: TeamConfig,

    /// The skill library every worker draws on.
    #[serde(default)]
    pub skills: SkillsConfig,

    pub kafka: KafkaConfig,
    pub server: ServerConfig,
    pub cron: CronConfig,
    pub tools: ToolsConfig,
    pub observability: ObservabilityConfig,
}

// ---------------------------------------------------------------------------
// Defaults
// ---------------------------------------------------------------------------

mod defaults {
    pub fn base_url() -> String {
        "https://api.openai.com/v1".into()
    }
    pub fn primary_model() -> String {
        "gpt-5.2".into()
    }
    pub fn fast_model() -> String {
        "gpt-5.2-mini".into()
    }
    pub fn max_turns() -> usize {
        50
    }
    pub fn temperature() -> f64 {
        0.1
    }
    pub fn system_prompt() -> String {
        "You are Minion, a headless autonomous operations agent. \
         Use the provided tools to accomplish the task. \
         Prefer acting over asking. When the task is complete, reply with a concise \
         plain-text summary of what you did and what the result was."
            .into()
    }
    pub fn brokers() -> String {
        "localhost:9092".into()
    }
    pub fn input_topic() -> String {
        "agent.input".into()
    }
    pub fn output_topic() -> String {
        "agent.output".into()
    }
    pub fn monitor_topic() -> String {
        "agent.monitor".into()
    }
    pub fn group_id() -> String {
        "minion-agent".into()
    }
    pub fn api_bind() -> String {
        "0.0.0.0:8080".into()
    }
    pub fn health_bind() -> String {
        "0.0.0.0:9090".into()
    }
    pub fn cron_schedule() -> String {
        "0 */15 * * * *".into()
    }
    pub fn cron_prompt() -> String {
        "Run the scheduled maintenance sweep and report anything anomalous.".into()
    }
    pub fn file_root() -> String {
        "./workspace".into()
    }
    pub fn max_file_bytes() -> usize {
        1024 * 1024
    }
    pub fn http_timeout_secs() -> u64 {
        30
    }
    pub fn sql_max_rows() -> usize {
        500
    }
    pub fn database_max_connections() -> u32 {
        2
    }
    pub fn database_idle_timeout_secs() -> u64 {
        300
    }
    pub fn log_filter() -> String {
        "info,minion=debug".into()
    }
    pub fn heartbeat_secs() -> u64 {
        60
    }
    pub fn trace_buffer() -> usize {
        crate::monitor::trace::DEFAULT_BUFFER
    }
    pub fn trace_detail_bytes() -> usize {
        crate::monitor::trace::DEFAULT_MAX_DETAIL_BYTES
    }
    pub fn shutdown_grace_secs() -> u64 {
        30
    }
    pub fn service_name() -> String {
        "minion".into()
    }
    pub fn bool_true() -> bool {
        true
    }
    pub fn max_blocking_threads() -> usize {
        4
    }
    pub fn max_concurrent_runs() -> usize {
        4
    }
    pub fn queue_capacity() -> usize {
        64
    }
    pub fn max_history_messages() -> usize {
        40
    }
    pub fn max_tool_result_bytes() -> usize {
        8 * 1024
    }
    pub fn max_transcript_calls() -> usize {
        100
    }
    pub fn llm_timeout_secs() -> u64 {
        120
    }
    pub fn llm_max_retries() -> u32 {
        2
    }
    pub fn llm_backoff_ms() -> u64 {
        500
    }
    pub fn llm_backoff_max_ms() -> u64 {
        8_000
    }
    pub fn tool_timeout_secs() -> u64 {
        60
    }
    pub fn run_timeout_secs() -> u64 {
        900
    }
    pub fn breaker_threshold() -> u32 {
        5
    }
    pub fn breaker_cooldown_secs() -> u64 {
        30
    }
    pub fn stall_timeout_secs() -> u64 {
        600
    }
    pub fn team_name() -> String {
        "minion-team".into()
    }
    pub fn inbox_capacity() -> usize {
        64
    }
    pub fn max_message_bytes() -> usize {
        4 * 1024
    }
    pub fn skill_dirs() -> Vec<String> {
        vec!["./skills".into()]
    }
    pub fn max_skill_bytes() -> usize {
        32 * 1024
    }
    pub fn worker_role() -> String {
        "worker".into()
    }
    pub fn replicas() -> usize {
        1
    }
}

// `Default` is derived by hand so that each field reuses the same `defaults::*`
// function serde uses -- one source of truth for every default value.
macro_rules! default_via_serde {
    ($t:ty) => {
        impl Default for $t {
            fn default() -> Self {
                serde_json::from_value(serde_json::json!({})).expect(
                    "every field of this struct has a serde default, so `{}` must deserialize",
                )
            }
        }
    };
}

default_via_serde!(LlmConfig);
default_via_serde!(KafkaConfig);
default_via_serde!(ServerConfig);
default_via_serde!(CronConfig);
default_via_serde!(ToolsConfig);
default_via_serde!(ObservabilityConfig);
default_via_serde!(RuntimeConfig);
default_via_serde!(ResilienceConfig);
default_via_serde!(TeamConfig);
default_via_serde!(SkillsConfig);

impl Default for Config {
    fn default() -> Self {
        Self {
            service_name: defaults::service_name(),
            instance_id: None,
            llm: LlmConfig::default(),
            models: Vec::new(),
            workers: Vec::new(),
            runtime: RuntimeConfig::default(),
            resilience: ResilienceConfig::default(),
            team: TeamConfig::default(),
            skills: SkillsConfig::default(),
            kafka: KafkaConfig::default(),
            server: ServerConfig::default(),
            cron: CronConfig::default(),
            tools: ToolsConfig::default(),
            observability: ObservabilityConfig::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// Loading
// ---------------------------------------------------------------------------

impl Config {
    /// Build the layered figment without extracting it.
    ///
    /// Split out from [`Config::load`] so tests can substitute their own layers.
    pub fn figment() -> Figment {
        // An explicit path matters once configuration stops being a handful of
        // env vars: a multi-worker team is a real file, and in a container it
        // arrives on a mounted volume rather than next to the binary.
        let path = std::env::var("MINION_CONFIG").unwrap_or_else(|_| "minion.toml".to_string());
        Self::figment_at(&path)
    }

    /// The layered figment reading `path` as its file layer.
    pub fn figment_at(path: &str) -> Figment {
        let mut fig = Figment::from(Serialized::defaults(Config::default()))
            .merge(Toml::file(path))
            .merge(Env::prefixed("MINION_").split("__"));

        // Convenience aliases so the runtime drops into existing deployments
        // that already export the conventional provider variables.
        if let Ok(key) = std::env::var("OPENAI_API_KEY") {
            fig = fig.join(("llm.api_key", key));
        }
        if let Ok(url) = std::env::var("DATABASE_URL") {
            fig = fig.join(("tools.database_url", url));
        }
        fig
    }

    /// Load and validate configuration from the standard layers.
    pub fn load() -> Result<Self> {
        Self::from_figment(Self::figment())
    }

    /// Extract and validate from an arbitrary figment (used by tests).
    pub fn from_figment(figment: Figment) -> Result<Self> {
        let config: Config = figment
            .extract()
            .map_err(|e| MinionError::Config(e.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    /// Enforce invariants that types alone cannot express.
    pub fn validate(&self) -> Result<()> {
        if self.llm.max_turns == 0 {
            return Err(MinionError::Config(
                "llm.max_turns must be at least 1".into(),
            ));
        }
        if self.llm.primary_model.trim().is_empty() {
            return Err(MinionError::Config(
                "llm.primary_model must not be empty".into(),
            ));
        }
        if self.skills.enabled && self.skills.max_skill_bytes == 0 {
            return Err(MinionError::Config(
                "skills.max_skill_bytes must be at least 1; zero truncates every skill to \
                 nothing, which is indistinguishable from an agent ignoring them"
                    .into(),
            ));
        }
        if self.observability.heartbeat_secs == 0 {
            return Err(MinionError::Config(
                "observability.heartbeat_secs must be at least 1".into(),
            ));
        }
        if self.tools.max_file_bytes == 0 {
            return Err(MinionError::Config(
                "tools.max_file_bytes must be at least 1".into(),
            ));
        }
        if self.runtime.max_concurrent_runs == 0 {
            return Err(MinionError::Config(
                "runtime.max_concurrent_runs must be at least 1".into(),
            ));
        }
        if self.runtime.queue_capacity == 0 {
            return Err(MinionError::Config(
                "runtime.queue_capacity must be at least 1".into(),
            ));
        }
        // Four is the floor at which compaction still leaves a usable
        // conversation: the task, the elision notice, and one intact
        // tool-call/tool-result pair.
        if self.runtime.max_history_messages < 4 {
            return Err(MinionError::Config(
                "runtime.max_history_messages must be at least 4 (task, elision notice, and one tool call/result pair)".into(),
            ));
        }
        if self.runtime.max_tool_result_bytes == 0 {
            return Err(MinionError::Config(
                "runtime.max_tool_result_bytes must be at least 1".into(),
            ));
        }
        if self.resilience.llm_timeout_secs == 0 {
            return Err(MinionError::Config(
                "resilience.llm_timeout_secs must be at least 1 (0 would mean \"never wait\")"
                    .into(),
            ));
        }
        if self.resilience.tool_timeout_secs == 0 {
            return Err(MinionError::Config(
                "resilience.tool_timeout_secs must be at least 1".into(),
            ));
        }
        if self.team.inbox_capacity == 0 {
            return Err(MinionError::Config(
                "team.inbox_capacity must be at least 1".into(),
            ));
        }

        // --- models -------------------------------------------------------
        let mut model_names = std::collections::BTreeSet::new();
        for model in &self.models {
            if model.name.trim().is_empty() {
                return Err(MinionError::Config("every model needs a name".into()));
            }
            if model.model.trim().is_empty() {
                return Err(MinionError::Config(format!(
                    "model `{}` has an empty `model` id",
                    model.name
                )));
            }
            if !model_names.insert(model.name.as_str()) {
                return Err(MinionError::Config(format!(
                    "duplicate model name: {}",
                    model.name
                )));
            }
        }
        for model in &self.models {
            if let Some(fallback) = &model.fallback {
                if fallback == &model.name {
                    return Err(MinionError::Config(format!(
                        "model `{}` falls back to itself",
                        model.name
                    )));
                }
                if !model_names.contains(fallback.as_str()) {
                    return Err(MinionError::Config(format!(
                        "model `{}` falls back to unknown model `{fallback}`",
                        model.name
                    )));
                }
            }
        }

        // --- workers ------------------------------------------------------
        let catalogue = self.effective_models();
        let known: std::collections::BTreeSet<&str> =
            catalogue.iter().map(|m| m.name.as_str()).collect();
        let mut worker_names = std::collections::BTreeSet::new();
        for worker in &self.workers {
            if worker.name.trim().is_empty() {
                return Err(MinionError::Config("every worker needs a name".into()));
            }
            if worker.replicas == 0 {
                return Err(MinionError::Config(format!(
                    "worker `{}` has replicas = 0; remove it instead",
                    worker.name
                )));
            }
            if let Some(max_turns) = worker.max_turns
                && max_turns == 0
            {
                return Err(MinionError::Config(format!(
                    "worker `{}`: max_turns must be at least 1",
                    worker.name
                )));
            }
            // A typo'd model name would otherwise surface as a 404 from the
            // provider on this worker's first task, hours after deploy.
            if let Some(model) = &worker.model
                && !known.contains(model.as_str())
            {
                return Err(MinionError::Config(format!(
                    "worker `{}` references unknown model `{model}`",
                    worker.name
                )));
            }
            if let Some(role) = &worker.model_role
                && !catalogue.iter().any(|m| m.serves(role))
            {
                return Err(MinionError::Config(format!(
                    "worker `{}` wants model role `{role}`, which no model serves",
                    worker.name
                )));
            }
        }
        // Expanded, because replicas of `api` and a worker literally named
        // `api-2` would collide in the routing table.
        for worker in self.effective_workers() {
            if !worker_names.insert(worker.name.clone()) {
                return Err(MinionError::Config(format!(
                    "duplicate worker name: {}",
                    worker.name
                )));
            }
        }

        // F17/1B.7: with the bundled broker gone, an operator who turns the
        // trigger on has to say where the bus is. `brokers` defaults to a
        // localhost address, so an empty value used to mean "connect to
        // nothing and retry forever" -- a consumer that looks healthy and
        // receives no work.
        if self.kafka.enabled && self.kafka.brokers.trim().is_empty() {
            return Err(MinionError::Config(
                "kafka.enabled = true but kafka.brokers is empty. Set MINION_KAFKA__BROKERS \
                 to your bus (e.g. `broker-1:9092`), or leave the trigger off. The default \
                 deployment no longer bundles a broker."
                    .into(),
            ));
        }

        // F16: not an error -- a deliberately serial deployment is legitimate --
        // but silence here is what turned a 6x throughput loss into something
        // nobody noticed for the life of the project.
        if let Some(advice) = self.concurrency_advice() {
            tracing::warn!("{advice}");
        }

        // A duplicate MCP server name would make tool namespacing ambiguous.
        let mut seen = std::collections::BTreeSet::new();
        for server in &self.tools.mcp_servers {
            if !seen.insert(server.name()) {
                return Err(MinionError::Config(format!(
                    "duplicate mcp server name: {}",
                    server.name()
                )));
            }
        }
        Ok(())
    }

    /// The model catalogue actually used at runtime.
    ///
    /// When no `[[models]]` are declared, the legacy `[llm]` pair is presented
    /// as a two-model catalogue. That is what lets role-based routing work for
    /// a deployment that never heard of roles: `planning` and `coding` land on
    /// the primary model, `fast` and `summary` on the cheap one.
    pub fn effective_models(&self) -> Vec<ModelConfig> {
        if !self.models.is_empty() {
            return self.models.clone();
        }

        let primary = ModelConfig {
            name: "primary".into(),
            model: self.llm.primary_model.clone(),
            provider: Some(self.llm.provider),
            base_url: Some(self.llm.base_url.clone()),
            api_key: Some(self.llm.api_key.clone()),
            roles: vec![
                ModelRole::new(ModelRole::DEFAULT),
                ModelRole::new(ModelRole::PLANNING),
                ModelRole::new(ModelRole::CODING),
            ],
            description: "Primary reasoning and tool-orchestration model.".into(),
            temperature: Some(self.llm.temperature),
            max_tokens: self.llm.max_tokens,
            fallback: (self.llm.fallback_enabled && self.llm.fast_model != self.llm.primary_model)
                .then(|| "fast".to_string()),
        };

        if self.llm.fast_model == self.llm.primary_model {
            return vec![primary];
        }

        vec![
            primary,
            ModelConfig {
                name: "fast".into(),
                model: self.llm.fast_model.clone(),
                provider: Some(self.llm.provider),
                base_url: Some(self.llm.base_url.clone()),
                api_key: Some(self.llm.api_key.clone()),
                roles: vec![
                    ModelRole::new(ModelRole::FAST),
                    ModelRole::new(ModelRole::SUMMARY),
                ],
                description: "Cheap, fast model for simple work and fallback.".into(),
                temperature: Some(self.llm.temperature),
                max_tokens: self.llm.max_tokens,
                fallback: None,
            },
        ]
    }

    /// The workers actually started, with `replicas` expanded.
    ///
    /// An empty `[[workers]]` list yields exactly one worker configured from
    /// the top-level settings, so adding worker support changed no existing
    /// deployment's behaviour.
    pub fn effective_workers(&self) -> Vec<WorkerConfig> {
        if self.workers.is_empty() {
            return WorkerConfig::implicit(&self.service_name, self.runtime.max_concurrent_runs)
                .expand();
        }
        self.workers.iter().flat_map(WorkerConfig::expand).collect()
    }

    /// Total worker replicas this configuration will start.
    ///
    /// This -- not `max_concurrent_runs` -- is the ceiling on how many agent
    /// runs can be in flight, because a worker executes one task at a time.
    pub fn total_replicas(&self) -> usize {
        self.effective_workers().len()
    }

    /// Why the configured concurrency cannot be reached, if it cannot.
    ///
    /// Returned rather than logged so `check` can print it, `validate` can warn
    /// with it, and a test can assert on it. An operator who sets
    /// `max_concurrent_runs = 16` and measures a throughput of one deserves to
    /// be told which of their two numbers is doing nothing (F16).
    pub fn concurrency_advice(&self) -> Option<String> {
        let replicas = self.total_replicas();
        let cap = self.runtime.max_concurrent_runs;
        if replicas >= cap {
            return None;
        }
        Some(format!(
            "runtime.max_concurrent_runs = {cap} but only {replicas} worker replica(s) are \
             configured, so at most {replicas} run(s) can ever be in flight: a worker executes \
             one task at a time and the semaphore can only reduce concurrency, never create it. \
             Raise `replicas` on a [[workers]] entry (they cost ~250 KB each) or lower \
             `max_concurrent_runs` so the two numbers agree."
        ))
    }

    /// Whether any long-running trigger is enabled.
    ///
    /// If none are, `serve` has nothing to do and should say so rather than
    /// idling forever holding a container slot.
    pub fn has_any_daemon_trigger(&self) -> bool {
        self.kafka.enabled || self.server.enabled || self.cron.enabled
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// A figment seeded only with defaults -- no env, no files. Keeps tests
    /// hermetic and parallel-safe.
    fn base() -> Figment {
        Figment::from(Serialized::defaults(Config::default()))
    }

    #[test]
    fn defaults_are_self_consistent_and_valid() {
        let config = Config::from_figment(base()).expect("defaults must validate");
        assert_eq!(config.service_name, "minion");
        assert_eq!(config.llm.max_turns, 50);
        assert_eq!(config.llm.provider, Provider::OpenAi);
        assert_eq!(config.observability.heartbeat_secs, 60);
        // Triggers are opt-in: a bare `minion` must not start listening on
        // anything the operator did not ask for.
        assert!(!config.kafka.enabled);
        assert!(!config.server.enabled);
        assert!(!config.cron.enabled);
        assert!(!config.has_any_daemon_trigger());
    }

    #[test]
    fn nested_overrides_apply() {
        let config = Config::from_figment(
            base()
                .merge(("llm.max_turns", 3))
                .merge(("llm.primary_model", "deepseek-chat"))
                .merge(("kafka.brokers", "kafka-1:9092"))
                .merge(("kafka.enabled", true)),
        )
        .expect("overrides must validate");

        assert_eq!(config.llm.max_turns, 3);
        assert_eq!(config.llm.primary_model, "deepseek-chat");
        assert_eq!(config.kafka.brokers, "kafka-1:9092");
        assert!(config.kafka.enabled);
        assert!(config.has_any_daemon_trigger());
        // Untouched fields keep their defaults.
        assert_eq!(config.kafka.input_topic, "agent.input");
    }

    #[test]
    fn zero_max_turns_is_rejected() {
        let err = Config::from_figment(base().merge(("llm.max_turns", 0)))
            .expect_err("max_turns=0 would make the ReAct loop a no-op");
        assert!(matches!(err, MinionError::Config(_)));
        assert!(err.to_string().contains("max_turns"));
    }

    #[test]
    fn empty_primary_model_is_rejected() {
        let err = Config::from_figment(base().merge(("llm.primary_model", "   ")))
            .expect_err("an empty model name only fails later, at request time");
        assert!(err.to_string().contains("primary_model"));
    }

    #[test]
    fn zero_heartbeat_is_rejected() {
        let err = Config::from_figment(base().merge(("observability.heartbeat_secs", 0)))
            .expect_err("a zero-period heartbeat would spin the executor");
        assert!(err.to_string().contains("heartbeat_secs"));
    }

    #[test]
    fn duplicate_mcp_server_names_are_rejected() {
        let servers = vec![
            McpServerConfig::Stdio {
                name: "fs".into(),
                command: "mcp-fs".into(),
                args: vec![],
            },
            McpServerConfig::Http {
                name: "fs".into(),
                url: "http://localhost:3000/mcp".into(),
                bearer_token: None,
            },
        ];
        let err = Config::from_figment(base().merge(("tools.mcp_servers", servers)))
            .expect_err("duplicate names make tool namespacing ambiguous");
        assert!(err.to_string().contains("duplicate mcp server"));
    }

    #[test]
    fn mcp_servers_deserialize_from_tagged_json() {
        // Operators configure MCP servers as a JSON array in one env var, so the
        // tagged representation has to round-trip.
        let json = serde_json::json!([
            {"transport": "stdio", "name": "files", "command": "npx", "args": ["-y", "@mcp/files"]},
            {"transport": "http", "name": "crm", "url": "https://crm.internal/mcp"}
        ]);
        let servers: Vec<McpServerConfig> = serde_json::from_value(json).expect("must parse");
        assert_eq!(servers.len(), 2);
        assert_eq!(servers[0].name(), "files");
        assert_eq!(servers[1].name(), "crm");
        assert!(matches!(servers[1], McpServerConfig::Http { .. }));
    }

    // -----------------------------------------------------------------
    // Model catalogue
    // -----------------------------------------------------------------

    fn model(name: &str, roles: &[&str]) -> ModelConfig {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "model": format!("{name}-v1"),
            "roles": roles,
        }))
        .expect("valid model")
    }

    #[test]
    fn a_single_model_deployment_still_gets_role_routing() {
        // No `[[models]]` at all: the legacy `[llm]` pair has to present itself
        // as a catalogue, or every role lookup in the runtime would fail on a
        // configuration that was valid yesterday.
        let config = Config::from_figment(base()).expect("defaults validate");
        let catalogue = config.effective_models();

        assert_eq!(catalogue.len(), 2, "primary and fast");
        let planning = catalogue
            .iter()
            .find(|m| m.serves(&ModelRole::new("planning")))
            .expect("planning must route somewhere");
        assert_eq!(planning.model, config.llm.primary_model);

        let summary = catalogue
            .iter()
            .find(|m| m.serves(&ModelRole::new("summary")))
            .expect("summary must route somewhere");
        assert_eq!(summary.model, config.llm.fast_model);
    }

    #[test]
    fn identical_primary_and_fast_models_collapse_to_one_entry() {
        let config =
            Config::from_figment(base().merge(("llm.fast_model", "gpt-5.2"))).expect("validates");
        assert_eq!(config.llm.primary_model, "gpt-5.2");
        assert_eq!(
            config.effective_models().len(),
            1,
            "one endpoint should not be listed twice"
        );
    }

    #[test]
    fn declared_models_replace_the_implicit_catalogue() {
        let models = vec![
            model("planner", &["planning", "default"]),
            model("coder", &["coding"]),
        ];
        let config =
            Config::from_figment(base().merge(("models", models))).expect("models validate");

        let catalogue = config.effective_models();
        assert_eq!(catalogue.len(), 2);
        assert_eq!(catalogue[0].name, "planner");
        assert!(catalogue[1].serves(&ModelRole::new("coding")));
    }

    #[test]
    fn a_model_inherits_endpoint_and_credential_from_the_llm_block() {
        // The common shape is one gateway, many model ids: repeating the key on
        // every entry is how a rotation gets half-applied.
        let llm = LlmConfig {
            api_key: "sk-shared".into(),
            base_url: "https://gateway.internal/v1".into(),
            ..Default::default()
        };

        let entry = model("coder", &["coding"]);
        let resolved = entry.resolved(&llm);

        assert_eq!(resolved.api_key, "sk-shared");
        assert_eq!(resolved.base_url, "https://gateway.internal/v1");
        assert_eq!(resolved.model, "coder-v1");
    }

    #[test]
    fn a_model_may_override_endpoint_and_credential() {
        let llm = LlmConfig::default();
        let entry: ModelConfig = serde_json::from_value(serde_json::json!({
            "name": "local",
            "model": "qwen3-32b",
            "base_url": "http://vllm:8000/v1",
            "api_key": "local-key",
            "provider": "openai_responses",
            "roles": ["summary"],
            "description": "on-prem summarizer",
        }))
        .expect("valid");

        let resolved = entry.resolved(&llm);
        assert_eq!(resolved.base_url, "http://vllm:8000/v1");
        assert_eq!(resolved.api_key, "local-key");
        assert_eq!(resolved.provider, Provider::OpenAiResponses);
    }

    #[test]
    fn model_roles_are_case_insensitive() {
        // Config is hand-written; `Coding` and `coding` must not be two roles.
        let entry: ModelConfig = serde_json::from_value(serde_json::json!({
            "name": "c", "model": "m", "roles": ["Coding", " SUMMARY "],
        }))
        .expect("valid");
        assert!(entry.serves(&ModelRole::new("coding")));
        assert!(entry.serves(&ModelRole::new("summary")));
    }

    #[test]
    fn duplicate_model_names_are_rejected() {
        let models = vec![
            model("planner", &["planning"]),
            model("planner", &["coding"]),
        ];
        let err =
            Config::from_figment(base().merge(("models", models))).expect_err("ambiguous routing");
        assert!(err.to_string().contains("duplicate model name"));
    }

    #[test]
    fn a_model_falling_back_to_an_unknown_model_is_rejected() {
        let mut entry = model("planner", &["planning"]);
        entry.fallback = Some("ghost".into());
        let err = Config::from_figment(base().merge(("models", vec![entry])))
            .expect_err("dangling fallback");
        assert!(err.to_string().contains("unknown model `ghost`"));
    }

    #[test]
    fn a_model_falling_back_to_itself_is_rejected() {
        let mut entry = model("planner", &["planning"]);
        entry.fallback = Some("planner".into());
        let err = Config::from_figment(base().merge(("models", vec![entry])))
            .expect_err("self-fallback is an infinite loop waiting to happen");
        assert!(err.to_string().contains("falls back to itself"));
    }

    // -----------------------------------------------------------------
    // Kafka: optional capability, secured bus, no secrets in renderings
    // -----------------------------------------------------------------

    #[test]
    fn the_trigger_refuses_to_start_without_a_bus() {
        // 1B.7. Failing `check` is the point: this is the preflight that runs
        // before the container starts consuming anything.
        let error = Config::from_figment(
            base()
                .merge(("kafka.enabled", true))
                .merge(("kafka.brokers", "")),
        )
        .expect_err("an enabled trigger with nowhere to connect must not validate");

        let message = error.to_string();
        assert!(
            message.contains("MINION_KAFKA__BROKERS"),
            "the error must name the knob that fixes it: {message}"
        );
    }

    #[test]
    fn an_external_bus_is_all_the_trigger_needs() {
        let config = Config::from_figment(
            base()
                .merge(("kafka.enabled", true))
                .merge(("kafka.brokers", "pkc-abc.eu-west-1.aws.confluent.cloud:9092")),
        )
        .expect("an external broker address is a complete configuration");
        assert!(config.kafka.enabled);
    }

    #[test]
    fn kafka_config_parses_without_the_feature() {
        // F19. Config must stay portable across a fleet of mixed builds: a
        // REST-only binary that refused to parse shared TOML would make the
        // feature gate a deployment problem instead of a build one.
        let config = Config::from_figment(
            base()
                .merge(("kafka.brokers", "broker:9092"))
                .merge(("kafka.input_topic", "agent.input"))
                .merge(("kafka.tool_allowed_topics", vec!["agent.events"])),
        )
        .expect("kafka settings parse on every build");

        assert_eq!(config.kafka.brokers, "broker:9092");
        assert_eq!(config.kafka.tool_allowed_topics, vec!["agent.events"]);
    }

    #[test]
    fn kafka_credentials_are_redacted_in_config_rendering() {
        // F18. Credentials can live in `extra` the moment a secured external
        // bus is reachable, so the guard rail ships with the capability rather
        // than after the first `{config:?}` line that includes it.
        let mut config = KafkaConfig::default();
        config
            .extra
            .insert("sasl.username".into(), "minion".into());
        config
            .extra
            .insert("sasl.password".into(), "hunter2-do-not-log".into());
        config
            .extra
            .insert("security.protocol".into(), "SASL_SSL".into());

        let debug = format!("{config:?}");
        let json = serde_json::to_string(&config).expect("serializes");

        for rendering in [&debug, &json] {
            assert!(
                !rendering.contains("hunter2-do-not-log"),
                "a credential reached a rendering: {rendering}"
            );
            assert!(
                rendering.contains("sasl.password"),
                "the *key* must survive -- \"is it set at all\" is the first \
                 question a broker refusal raises: {rendering}"
            );
            assert!(
                rendering.contains("SASL_SSL"),
                "non-secret properties must stay legible: {rendering}"
            );
        }
    }

    #[test]
    fn anything_that_looks_like_a_secret_is_redacted() {
        // An allowlist of exact property names would miss the next one
        // librdkafka adds, and a missed one is a credential in a log.
        assert!(KafkaConfig::is_secret_property("sasl.password"));
        assert!(KafkaConfig::is_secret_property("SASL.PASSWORD"));
        assert!(KafkaConfig::is_secret_property("ssl.key.password"));
        assert!(KafkaConfig::is_secret_property(
            "sasl.oauthbearer.client.secret"
        ));
        assert!(!KafkaConfig::is_secret_property("sasl.mechanisms"));
        assert!(!KafkaConfig::is_secret_property("bootstrap.servers"));
    }

    #[test]
    fn the_default_event_sink_exists_without_a_broker() {
        // F21: the whole point. A default build must have somewhere to put a
        // run envelope, or making Kafka optional trades a footprint problem
        // for a correctness one.
        let config = Config::from_figment(base()).expect("validates");
        assert_eq!(config.observability.sink, EventSink::Stdout);
    }

    #[test]
    fn the_event_sink_is_settable_from_the_environment_shape() {
        let config =
            Config::from_figment(base().merge(("observability.sink", "none"))).expect("validates");
        assert_eq!(config.observability.sink, EventSink::None);
    }

    // Workers
    // -----------------------------------------------------------------

    fn worker(name: &str) -> WorkerConfig {
        serde_json::from_value(serde_json::json!({"name": name})).expect("valid worker")
    }

    #[test]
    fn no_declared_workers_yields_enough_replicas_to_reach_the_concurrency_cap() {
        // F16. This test previously asserted exactly one implicit worker, which
        // is what made `max_concurrent_runs = 4` a number that did nothing:
        // four permits against one worker that runs one task at a time is
        // indistinguishable from one permit. The defaults now derive from each
        // other instead of contradicting each other.
        let config = Config::from_figment(base()).expect("validates");
        let workers = config.effective_workers();

        assert_eq!(
            workers.len(),
            config.runtime.max_concurrent_runs,
            "the implicit worker must be able to reach the configured concurrency"
        );
        assert!(workers.iter().all(|w| w.role == "worker"));
        assert!(workers.iter().all(|w| w.accepts_external));
        assert!(
            config.concurrency_advice().is_none(),
            "the shipped defaults must not warn about themselves"
        );
    }

    #[test]
    fn a_serial_deployment_stays_serial_and_is_told_why() {
        // Setting the cap to 1 is a legitimate choice (a single-tenant box, a
        // rate-limited provider), so it must still produce exactly one worker
        // and no advice.
        let config = Config::from_figment(base().merge(("runtime.max_concurrent_runs", 1)))
            .expect("validates");
        assert_eq!(config.effective_workers().len(), 1);
        assert_eq!(config.effective_workers()[0].name, "minion");
        assert!(config.concurrency_advice().is_none());
    }

    #[test]
    fn declaring_too_few_replicas_for_the_cap_produces_advice() {
        // The other half of F16: an operator who *does* declare workers can
        // still write the contradiction, and gets told which number is inert.
        let config = Config::from_figment(
            base()
                .merge(("workers", vec![worker("solo")]))
                .merge(("runtime.max_concurrent_runs", 16)),
        )
        .expect("validates");

        let advice = config
            .concurrency_advice()
            .expect("1 replica against a cap of 16 must be reported");
        assert!(advice.contains("16"), "name the configured cap: {advice}");
        assert!(advice.contains('1'), "name the actual replica count: {advice}");
        assert!(
            advice.contains("replicas"),
            "name the knob that fixes it: {advice}"
        );
    }

    #[test]
    fn declared_workers_are_never_silently_replicated() {
        // An operator who wrote `[[workers]]` chose the topology; deriving
        // replicas from the cap there would override an explicit decision.
        let config = Config::from_figment(
            base()
                .merge(("workers", vec![worker("solo")]))
                .merge(("runtime.max_concurrent_runs", 8)),
        )
        .expect("validates");
        assert_eq!(config.effective_workers().len(), 1);
    }

    #[test]
    fn replicas_expand_into_distinctly_named_workers() {
        let mut hot = worker("indexer");
        hot.replicas = 3;
        let config = Config::from_figment(base().merge(("workers", vec![hot]))).expect("validates");

        let names: Vec<String> = config
            .effective_workers()
            .into_iter()
            .map(|w| w.name)
            .collect();
        assert_eq!(names, vec!["indexer-1", "indexer-2", "indexer-3"]);
    }

    #[test]
    fn a_single_replica_keeps_its_bare_name() {
        // Routing keys and dashboards should not gain a `-1` nobody wrote.
        let config = Config::from_figment(base().merge(("workers", vec![worker("solo")])))
            .expect("validates");
        assert_eq!(config.effective_workers()[0].name, "solo");
    }

    #[test]
    fn workers_carry_their_own_scope_skills_and_prompt() {
        let declared: WorkerConfig = serde_json::from_value(serde_json::json!({
            "name": "researcher",
            "role": "researcher",
            "description": "reads and summarizes",
            "skills": ["search", "summarize"],
            "system_prompt": "You research. You never write files.",
            "file_root": "./workspace/research",
            "deny_tools": ["kafka_publish"],
            "model_role": "summary",
            "max_turns": 5,
            "accepts_external": false,
        }))
        .expect("valid worker");

        let config =
            Config::from_figment(base().merge(("workers", vec![declared]))).expect("validates");
        let w = &config.effective_workers()[0];

        assert_eq!(w.role, "researcher");
        assert_eq!(w.file_root.as_deref(), Some("./workspace/research"));
        assert_eq!(w.deny_tools, vec!["kafka_publish"]);
        assert_eq!(w.skills, vec!["search", "summarize"]);
        assert_eq!(w.max_turns, Some(5));
        assert!(!w.accepts_external, "team-only workers stay off routing");
        assert_eq!(
            w.resolve_system_prompt("fallback").unwrap(),
            "You research. You never write files."
        );
    }

    #[test]
    fn skills_default_to_an_enabled_conventional_directory() {
        let config = SkillsConfig::default();
        assert!(config.enabled, "a skills directory should just work");
        assert_eq!(config.dirs, vec!["./skills"]);
        assert!(config.max_skill_bytes > 0);
    }

    #[test]
    fn skill_directories_are_configurable_and_ordered() {
        let config = Config::from_figment(base().merge((
            "skills",
            serde_json::json!({"dirs": ["./project/skills", "/etc/minion/skills"]}),
        )))
        .expect("validates");
        assert_eq!(
            config.skills.dirs,
            vec!["./project/skills", "/etc/minion/skills"],
            "first listed wins on a name collision, so order is meaningful"
        );
    }

    #[test]
    fn slash_commands_are_on_by_default_and_can_be_switched_off() {
        // An operator who types the procedure's name has already chosen it, so
        // the syntax is on out of the box; deployments whose prompts start with
        // a slash for other reasons can turn it off without losing skills.
        assert!(SkillsConfig::default().slash_commands);

        let config = Config::from_figment(
            base().merge(("skills", serde_json::json!({"slash_commands": false}))),
        )
        .expect("valid");
        assert!(!config.skills.slash_commands);
        assert!(config.skills.enabled, "the tool is a separate switch");
    }

    #[test]
    fn a_skills_ceiling_of_zero_is_rejected() {
        // A zero ceiling silently truncates every skill to nothing, which
        // looks exactly like an agent ignoring its instructions.
        let error = Config::from_figment(
            base().merge(("skills", serde_json::json!({"max_skill_bytes": 0}))),
        )
        .expect_err("must not validate");
        assert!(error.to_string().contains("max_skill_bytes"), "{error}");
    }

    #[test]
    fn a_worker_without_a_prompt_inherits_the_global_one() {
        let w = worker("plain");
        assert_eq!(
            w.resolve_system_prompt("global prompt").unwrap(),
            "global prompt"
        );
    }

    #[test]
    fn a_prompt_file_is_read_and_wins_over_the_inline_prompt() {
        // Long prompts belong in files; when both are present the file is the
        // more specific instruction.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("prompt.txt");
        std::fs::write(&path, "from the file").expect("write");

        let mut w = worker("filed");
        w.system_prompt = Some("inline".into());
        w.system_prompt_file = Some(path.to_string_lossy().into_owned());

        assert_eq!(w.resolve_system_prompt("global").unwrap(), "from the file");
    }

    #[test]
    fn an_unreadable_prompt_file_fails_rather_than_silently_falling_back() {
        // Running an agent with the wrong instructions is worse than not
        // starting it.
        let mut w = worker("filed");
        w.system_prompt_file = Some("/nonexistent/prompt.txt".into());
        let err = w
            .resolve_system_prompt("global")
            .expect_err("must fail loudly");
        assert!(err.to_string().contains("system_prompt_file"));
    }

    #[test]
    fn duplicate_worker_names_are_rejected_including_after_expansion() {
        let mut hot = worker("api");
        hot.replicas = 2;
        let clashing = worker("api-2");
        let err = Config::from_figment(base().merge(("workers", vec![hot, clashing])))
            .expect_err("expanded names collide in the routing table");
        assert!(err.to_string().contains("duplicate worker name"));
    }

    #[test]
    fn zero_replicas_is_rejected() {
        let mut w = worker("ghost");
        w.replicas = 0;
        let err = Config::from_figment(base().merge(("workers", vec![w])))
            .expect_err("a worker that never starts is a config bug");
        assert!(err.to_string().contains("replicas"));
    }

    #[test]
    fn a_worker_referencing_an_unknown_model_is_rejected_at_boot() {
        let mut w = worker("typo");
        w.model = Some("gpt-5.2-turbooo".into());
        let err = Config::from_figment(base().merge(("workers", vec![w])))
            .expect_err("would surface as a provider 404 hours after deploy");
        assert!(err.to_string().contains("unknown model"));
    }

    #[test]
    fn a_worker_wanting_an_unserved_role_is_rejected_at_boot() {
        let mut w = worker("vision");
        w.model_role = Some(ModelRole::new("vision"));
        let err = Config::from_figment(base().merge(("workers", vec![w])))
            .expect_err("no model serves `vision`");
        assert!(err.to_string().contains("no model serves"));
    }

    #[test]
    fn a_worker_may_name_a_declared_model() {
        let models = vec![model("coder", &["coding"])];
        let mut w = worker("dev");
        w.model = Some("coder".into());
        let config =
            Config::from_figment(base().merge(("models", models)).merge(("workers", vec![w])))
                .expect("validates");
        assert_eq!(
            config.effective_workers()[0].model.as_deref(),
            Some("coder")
        );
    }

    // -----------------------------------------------------------------
    // Runtime, resilience, team
    // -----------------------------------------------------------------

    #[test]
    fn memory_bounds_have_safe_defaults() {
        let config = Config::from_figment(base()).expect("validates");
        assert_eq!(config.runtime.max_history_messages, 40);
        assert_eq!(config.runtime.max_tool_result_bytes, 8 * 1024);
        assert_eq!(config.runtime.max_transcript_calls, 100);
        assert_eq!(config.runtime.max_concurrent_runs, 4);
        assert_eq!(config.runtime.queue_capacity, 64);
    }

    #[test]
    fn auto_worker_threads_are_capped_so_a_small_quota_stays_small() {
        // A 1-core container on a 64-core host must not allocate 64 stacks.
        let runtime = RuntimeConfig::default();
        assert_eq!(runtime.worker_threads, 0, "0 means auto");
        let effective = runtime.effective_worker_threads();
        assert!((1..=4).contains(&effective), "got {effective}");
    }

    #[test]
    fn explicit_worker_threads_are_honoured() {
        let config =
            Config::from_figment(base().merge(("runtime.worker_threads", 2))).expect("validates");
        assert_eq!(config.runtime.effective_worker_threads(), 2);
    }

    #[test]
    fn a_history_too_small_to_hold_an_exchange_is_rejected() {
        // Below four, compaction cannot keep the task, the elision notice, and
        // one intact call/result pair -- the model would re-fetch forever.
        let err = Config::from_figment(base().merge(("runtime.max_history_messages", 3)))
            .expect_err("too small to hold an exchange");
        assert!(err.to_string().contains("max_history_messages"));
        assert!(Config::from_figment(base().merge(("runtime.max_history_messages", 4))).is_ok());
    }

    #[test]
    fn a_zero_queue_capacity_is_rejected() {
        let err = Config::from_figment(base().merge(("runtime.queue_capacity", 0)))
            .expect_err("a zero queue accepts nothing");
        assert!(err.to_string().contains("queue_capacity"));
    }

    #[test]
    fn resilience_defaults_bound_every_wait() {
        let config = Config::from_figment(base()).expect("validates");
        let r = &config.resilience;
        assert_eq!(r.llm_timeout(), std::time::Duration::from_secs(120));
        assert_eq!(r.tool_timeout(), std::time::Duration::from_secs(60));
        assert_eq!(r.run_timeout(), Some(std::time::Duration::from_secs(900)));
        assert_eq!(r.stall_timeout(), Some(std::time::Duration::from_secs(600)));
        assert_eq!(r.llm_max_retries, 2);
        assert_eq!(r.breaker_threshold, 5);
    }

    #[test]
    fn a_zero_run_timeout_means_no_deadline() {
        // Some batch jobs legitimately run for hours; opting out must be
        // possible without setting an absurd number.
        let config = Config::from_figment(base().merge(("resilience.run_timeout_secs", 0)))
            .expect("validates");
        assert_eq!(config.resilience.run_timeout(), None);
        assert!(config.resilience.stall_timeout().is_some());
    }

    #[test]
    fn a_zero_llm_timeout_is_rejected() {
        let err = Config::from_figment(base().merge(("resilience.llm_timeout_secs", 0)))
            .expect_err("no timeout is how an agent wedges forever");
        assert!(err.to_string().contains("llm_timeout_secs"));
    }

    #[test]
    fn every_role_may_delegate_by_default() {
        let team = TeamConfig::default();
        assert!(team.may_delegate("leader"));
        assert!(team.may_delegate("worker"));
    }

    #[test]
    fn delegation_can_be_restricted_to_named_roles() {
        // Otherwise any worker can conscript the whole team, and a prompt
        // injection turns one compromised agent into all of them.
        let config = Config::from_figment(base().merge(("team.delegate_roles", vec!["leader"])))
            .expect("validates");
        assert!(config.team.may_delegate("leader"));
        assert!(
            config.team.may_delegate("LEADER"),
            "role names are labels, not identifiers"
        );
        assert!(!config.team.may_delegate("researcher"));
    }

    #[test]
    fn tool_blacklist_and_allowlist_are_configurable() {
        let config = Config::from_figment(
            base()
                .merge(("tools.denied", vec!["sql_query"]))
                .merge(("tools.allowed", vec!["file_access", "sql_query"])),
        )
        .expect("validates");
        assert_eq!(config.tools.denied, vec!["sql_query"]);
        assert_eq!(config.tools.allowed.len(), 2);
    }

    #[test]
    fn an_instance_id_may_be_pinned() {
        let config =
            Config::from_figment(base().merge(("instance_id", "prod-7"))).expect("validates");
        assert_eq!(config.instance_id.as_deref(), Some("prod-7"));
        assert_eq!(Config::default().instance_id, None, "generated by default");
    }

    #[test]
    fn a_toml_file_configures_a_whole_team() {
        // The shape an operator actually writes for a multi-agent deployment;
        // worth pinning down as a file rather than only as struct literals,
        // because TOML's array-of-tables syntax is where these get typo'd.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("minion.toml");
        std::fs::write(
            &path,
            r#"
service_name = "ops-agents"

[llm]
api_key = "sk-shared"
system_prompt = "You are an operations agent."

[team]
enabled = true
name = "ops"
delegate_roles = ["leader"]

[runtime]
max_concurrent_runs = 2

[tools]
denied = ["sql_query"]

[[models]]
name = "planner"
model = "gpt-5.2"
roles = ["default", "planning"]
description = "Deep reasoning and delegation."
fallback = "local"

[[models]]
name = "local"
model = "qwen3-32b"
base_url = "http://vllm:8000/v1"
roles = ["summary", "fast"]
description = "On-prem summarizer."

[[workers]]
name = "lead"
role = "leader"
description = "Breaks work down and delegates it."
model_role = "planning"

[[workers]]
name = "researcher"
role = "researcher"
replicas = 2
skills = ["search", "summarize"]
model_role = "summary"
file_root = "./workspace/research"
deny_tools = ["kafka_publish"]
accepts_external = false
"#,
        )
        .expect("write config");

        let config = Config::from_figment(Config::figment_at(path.to_str().unwrap()))
            .expect("the file must parse and validate");

        assert_eq!(config.service_name, "ops-agents");
        assert!(config.team.enabled);
        assert!(!config.team.may_delegate("researcher"));
        assert_eq!(config.runtime.max_concurrent_runs, 2);
        assert_eq!(config.tools.denied, vec!["sql_query"]);

        assert_eq!(config.models.len(), 2);
        assert_eq!(config.models[0].fallback.as_deref(), Some("local"));
        assert!(config.models[1].serves(&ModelRole::new("summary")));

        // Replicas expand, and the team-only worker stays off external routing.
        let workers = config.effective_workers();
        assert_eq!(
            workers.iter().map(|w| w.name.as_str()).collect::<Vec<_>>(),
            vec!["lead", "researcher-1", "researcher-2"]
        );
        assert!(workers[0].accepts_external);
        assert!(!workers[1].accepts_external);
        assert_eq!(workers[1].deny_tools, vec!["kafka_publish"]);
    }

    #[test]
    fn the_shipped_example_config_is_valid() {
        // Documentation that does not parse is worse than none: an operator
        // copies it, the process refuses to start, and the example is what
        // they trusted. This test is what stops the example drifting.
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/minion.example.toml");
        let config = Config::from_figment(Config::figment_at(path))
            .expect("minion.example.toml must parse and validate");

        assert!(config.team.enabled);
        assert_eq!(config.models.len(), 3);
        assert_eq!(
            config
                .effective_workers()
                .iter()
                .map(|w| w.name.clone())
                .collect::<Vec<_>>(),
            vec!["lead", "researcher-1", "researcher-2", "publisher"]
        );

        // The example scopes a worker to named skills. Those names have to
        // resolve against the skills the repository actually ships, or the
        // documented deployment starts with a worker missing its procedures.
        assert!(config.skills.enabled);
        assert_eq!(config.skills.dirs[0], "./skills");
        let (library, problems) = crate::skills::SkillLibrary::from_dirs(
            &[concat!(env!("CARGO_MANIFEST_DIR"), "/skills")],
            config.skills.max_skill_bytes,
        );
        assert!(problems.is_empty(), "{problems:?}");
        let researcher = config
            .effective_workers()
            .into_iter()
            .find(|w| w.name == "researcher-1")
            .expect("the example has a researcher");
        let (scoped, unknown) = library.subset(&researcher.skills);
        assert!(
            unknown.is_empty(),
            "example names a missing skill: {unknown:?}"
        );
        assert_eq!(scoped.len(), researcher.skills.len());

        // And the commands the example documents resolve against that scope:
        // `/incident-triage` in the README has to be a command this deployment
        // actually answers to.
        assert!(config.skills.slash_commands);
        assert_eq!(
            scoped
                .expand_invocations("/incident-triage prod is down")
                .invoked,
            vec!["incident-triage"]
        );
    }

    #[test]
    fn a_missing_config_file_is_not_an_error() {
        // Env-only deployments are the common case in a container.
        let config = Config::from_figment(Config::figment_at("/nonexistent/minion.toml"))
            .expect("absence is normal");
        assert_eq!(config.service_name, "minion");
    }

    #[test]
    fn defaults_round_trip_through_serde() {
        // `default_via_serde!` relies on every field having a serde default;
        // this test is what makes that macro safe to trust.
        let config = Config::default();
        let json = serde_json::to_value(&config).expect("serialize");
        let back: Config = serde_json::from_value(json).expect("deserialize");
        assert_eq!(back.llm.max_turns, config.llm.max_turns);
        assert_eq!(back.tools.file_root, config.tools.file_root);
    }
}
