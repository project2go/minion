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
    #[default]
    OpenAi,
    /// OpenAI *Responses* API (stateful, reasoning-item aware).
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
#[derive(Debug, Clone, Serialize, Deserialize)]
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
    /// Extra librdkafka properties passed through verbatim.
    #[serde(default)]
    pub extra: std::collections::BTreeMap<String, String>,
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
    /// External MCP servers to connect to at startup.
    #[serde(default)]
    pub mcp_servers: Vec<McpServerConfig>,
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
}

/// Root configuration object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// Service name attached to logs and heartbeats.
    #[serde(default = "defaults::service_name")]
    pub service_name: String,
    pub llm: LlmConfig,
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
        12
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
    pub fn log_filter() -> String {
        "info,minion=debug".into()
    }
    pub fn heartbeat_secs() -> u64 {
        60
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

impl Default for Config {
    fn default() -> Self {
        Self {
            service_name: defaults::service_name(),
            llm: LlmConfig::default(),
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
        let mut fig = Figment::from(Serialized::defaults(Config::default()))
            .merge(Toml::file("minion.toml"))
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
        assert_eq!(config.llm.max_turns, 12);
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
