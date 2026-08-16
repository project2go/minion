//! Provider configuration and model construction.
//!
//! Everything the runtime speaks to is OpenAI-wire-compatible, so a single
//! client type covers OpenAI, DeepSeek, vLLM, Ollama, Groq, Together and any
//! in-house gateway -- they differ only by `base_url` and model id. The
//! Responses API gets its own variant because it is a genuinely different
//! protocol, not just a different host.
//!
//! The concrete model types differ per protocol, so construction returns
//! `Arc<dyn Brain>`: the loop stays monomorphic-free and provider-blind.

use std::collections::BTreeMap;
use std::sync::Arc;

use rig_core::client::completion::CompletionClient;
use rig_core::providers::openai;

use crate::config::{Config, LlmConfig, ModelConfig, ModelRole, Provider, ResolvedModel};
use crate::error::{MinionError, Result};
use crate::llm::engine::{Brain, FallbackBrain, RigBrain};
use crate::llm::resilient::{CircuitBreaker, ResilientBrain};

/// The one HTTP client every outbound caller in the process shares.
///
/// **F5.** `reqwest::Client` is documented as cheap to clone and expensive to
/// build, and the expensive part is the TLS setup: each one constructs its own
/// rustls `ClientConfig`, parses its own copy of the root-certificate store, and
/// keeps its own connection pool. Minion built one per *model*, plus one per
/// HTTP MCP server -- and 14 to 17 ms of an 18 ms startup elapsed between the
/// "tool registry assembled" and "model catalogue assembled" log lines, which is
/// exactly that work. A `minion check` performed **750 `open` syscalls, 738 of
/// them under `/etc/ssl/certs`**: the trust store walked about three times by a
/// process whose entire job was to validate config and exit.
///
/// Sharing also improves connection reuse against a provider that serves
/// several models from one host, which is the common case.
pub fn shared_http_client(timeout_secs: u64) -> reqwest::Client {
    // Must precede the first client in the process: see
    // [`crate::install_crypto_provider`].
    crate::install_crypto_provider();
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(timeout_secs.max(1)))
        // Long-lived agents make sparse, bursty calls; keeping a warm
        // connection to the provider is worth more than the idle socket.
        .pool_idle_timeout(std::time::Duration::from_secs(90))
        .pool_max_idle_per_host(4)
        .build()
        // A client that cannot be built means the TLS backend is unusable, and
        // every default below is fine -- but `Client::new()` panics on the same
        // condition, so surface it as one clear failure rather than two.
        .unwrap_or_default()
}

/// Build a [`Brain`] for one named model using the configured provider.
pub fn build_model(
    config: &LlmConfig,
    model_name: &str,
    http: &reqwest::Client,
) -> Result<Arc<dyn Brain>> {
    if config.api_key.trim().is_empty() {
        return Err(MinionError::Config(
            "llm.api_key is empty (set MINION_LLM__API_KEY or OPENAI_API_KEY)".into(),
        ));
    }

    match config.provider {
        Provider::OpenAi => {
            // Chat Completions: the lingua franca of OpenAI-compatible servers.
            let client = openai::CompletionsClient::builder()
                .api_key(config.api_key.clone())
                .base_url(&config.base_url)
                .http_client(http.clone())
                .build()
                .map_err(|e| MinionError::Config(format!("failed to build llm client: {e}")))?;
            Ok(Arc::new(RigBrain::new(
                client.completion_model(model_name),
                model_name,
            )))
        }
        Provider::OpenAiResponses => {
            let client = openai::Client::builder()
                .api_key(config.api_key.clone())
                .base_url(&config.base_url)
                .http_client(http.clone())
                .build()
                .map_err(|e| MinionError::Config(format!("failed to build llm client: {e}")))?;
            Ok(Arc::new(RigBrain::new(
                client.completion_model(model_name),
                model_name,
            )))
        }
    }
}

/// Build the brain the agent actually runs on.
///
/// When `fallback_enabled` and the two model ids differ, the primary is wrapped
/// so that a provider-level failure transparently retries on the fast model.
pub fn build_brain(config: &LlmConfig, http: &reqwest::Client) -> Result<Arc<dyn Brain>> {
    let primary = build_model(config, &config.primary_model, http)?;

    if !config.fallback_enabled || config.fast_model == config.primary_model {
        return Ok(primary);
    }

    let fallback = build_model(config, &config.fast_model, http)?;
    Ok(Arc::new(FallbackBrain::new(primary, fallback)))
}

/// Build only the fast model, for tasks explicitly flagged as simple.
pub fn build_fast_brain(config: &LlmConfig, http: &reqwest::Client) -> Result<Arc<dyn Brain>> {
    build_model(config, &config.fast_model, http)
}

/// Build a [`Brain`] from a fully resolved model entry.
fn build_resolved(model: &ResolvedModel, http: &reqwest::Client) -> Result<Arc<dyn Brain>> {
    if model.api_key.trim().is_empty() {
        return Err(MinionError::Config(format!(
            "model `{}` has no api key (set its `api_key`, or llm.api_key for all models)",
            model.name
        )));
    }

    match model.provider {
        Provider::OpenAi => {
            let client = openai::CompletionsClient::builder()
                .api_key(model.api_key.clone())
                .base_url(&model.base_url)
                .http_client(http.clone())
                .build()
                .map_err(|e| {
                    MinionError::Config(format!("model `{}`: client build failed: {e}", model.name))
                })?;
            Ok(Arc::new(RigBrain::new(
                client.completion_model(&model.model),
                &model.model,
            )))
        }
        Provider::OpenAiResponses => {
            let client = openai::Client::builder()
                .api_key(model.api_key.clone())
                .base_url(&model.base_url)
                .http_client(http.clone())
                .build()
                .map_err(|e| {
                    MinionError::Config(format!("model `{}`: client build failed: {e}", model.name))
                })?;
            Ok(Arc::new(RigBrain::new(
                client.completion_model(&model.model),
                &model.model,
            )))
        }
    }
}

/// The catalogue of model endpoints, addressable by name or by role.
///
/// Routing by *role* rather than by model id is what lets a deployment swap
/// which model does the summarizing without touching a single worker
/// definition -- and what lets one worker use a frontier model for planning
/// while another uses a local 7B for triage.
pub struct ModelRegistry {
    brains: BTreeMap<String, Arc<dyn Brain>>,
    /// Role -> model name. First declaration wins, so ordering in config is
    /// the operator's precedence statement.
    roles: BTreeMap<ModelRole, String>,
    default_name: String,
    catalogue: Vec<ModelConfig>,
    /// Base URL inherited by models that declare none.
    default_base_url: String,
    /// One circuit breaker per endpoint, keyed by base URL.
    ///
    /// Per *endpoint* rather than per model because that is the real failure
    /// domain: when a gateway falls over, every model behind it is down, and
    /// making each one rediscover that separately multiplies the stall by the
    /// number of models.
    breakers: BTreeMap<String, Arc<CircuitBreaker>>,
}

// Hand-written because a `Brain` is a trait object with no `Debug` bound; the
// useful content is the routing table anyway, not the clients.
impl std::fmt::Debug for ModelRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ModelRegistry")
            .field("models", &self.names())
            .field("roles", &self.roles)
            .field("default", &self.default_name)
            .finish()
    }
}

impl ModelRegistry {
    /// Build every configured model, wiring per-model fallbacks.
    pub fn build(config: &Config, http: &reqwest::Client) -> Result<Self> {
        let catalogue = config.effective_models();
        if catalogue.is_empty() {
            return Err(MinionError::Config("no models are configured".into()));
        }

        // Two passes: bare brains first, then fallback wrappers, because a
        // fallback may name a model declared later in the file.
        //
        // Every brain is wrapped for resilience *before* being chained, so the
        // order of recovery is: retry the model, then fall back to another
        // model, then give up. Falling back on the first blip would abandon the
        // good model over a single 503.
        let mut breakers: BTreeMap<String, Arc<CircuitBreaker>> = BTreeMap::new();
        let mut bare: BTreeMap<String, Arc<dyn Brain>> = BTreeMap::new();
        for entry in &catalogue {
            let resolved = entry.resolved(&config.llm);
            let breaker = Arc::clone(
                breakers
                    .entry(resolved.base_url.clone())
                    .or_insert_with(|| Arc::new(CircuitBreaker::from_config(&config.resilience))),
            );
            let brain: Arc<dyn Brain> = Arc::new(
                ResilientBrain::new(build_resolved(&resolved, http)?, &config.resilience)
                    .with_breaker(breaker),
            );
            bare.insert(entry.name.clone(), brain);
        }

        let mut brains = BTreeMap::new();
        for entry in &catalogue {
            let chain = Self::chain(entry, &catalogue, &bare)?;
            brains.insert(entry.name.clone(), chain);
        }

        let mut roles: BTreeMap<ModelRole, String> = BTreeMap::new();
        for entry in &catalogue {
            for role in &entry.roles {
                roles
                    .entry(role.clone())
                    .or_insert_with(|| entry.name.clone());
            }
        }

        // Something must answer when a worker names no model at all.
        let default_name = roles
            .get(&ModelRole::default_role())
            .cloned()
            .unwrap_or_else(|| catalogue[0].name.clone());

        Ok(Self {
            brains,
            roles,
            default_name,
            catalogue,
            default_base_url: config.llm.base_url.clone(),
            breakers,
        })
    }

    /// The circuit breaker guarding a model's endpoint.
    pub fn breaker_for(&self, name: &str) -> Option<&Arc<CircuitBreaker>> {
        let entry = self.catalogue.iter().find(|m| m.name == name)?;
        let base_url = entry
            .base_url
            .clone()
            .unwrap_or_else(|| self.default_base_url.clone());
        self.breakers.get(&base_url)
    }

    /// Wrap `entry`'s brain in its fallback chain.
    ///
    /// Cycles are rejected rather than truncated: a fallback loop means a
    /// provider outage would spin between two dead endpoints instead of
    /// failing fast, which is exactly the stuck-agent failure mode we are
    /// trying to design out.
    fn chain(
        entry: &ModelConfig,
        catalogue: &[ModelConfig],
        bare: &BTreeMap<String, Arc<dyn Brain>>,
    ) -> Result<Arc<dyn Brain>> {
        let mut brain = Arc::clone(&bare[&entry.name]);
        let mut seen = vec![entry.name.clone()];
        let mut next = entry.fallback.clone();

        while let Some(name) = next {
            if seen.contains(&name) {
                return Err(MinionError::Config(format!(
                    "model fallback cycle: {} -> {name}",
                    seen.join(" -> ")
                )));
            }
            let target = catalogue
                .iter()
                .find(|m| m.name == name)
                .ok_or_else(|| MinionError::Config(format!("unknown fallback model `{name}`")))?;
            brain = Arc::new(FallbackBrain::new(brain, Arc::clone(&bare[&name])));
            seen.push(name);
            next = target.fallback.clone();
        }

        Ok(brain)
    }

    /// Look up by configured name.
    pub fn by_name(&self, name: &str) -> Option<Arc<dyn Brain>> {
        self.brains.get(name).map(Arc::clone)
    }

    /// Look up the model serving `role`.
    pub fn for_role(&self, role: &ModelRole) -> Option<Arc<dyn Brain>> {
        self.roles.get(role).and_then(|name| self.by_name(name))
    }

    /// The model used when nothing more specific is asked for.
    pub fn default_brain(&self) -> Arc<dyn Brain> {
        self.brains
            .get(&self.default_name)
            .map(Arc::clone)
            .expect("the default name is chosen from the catalogue at build time")
    }

    /// Resolve a worker's model preference: explicit name, then role, then the
    /// default. An unresolvable *explicit* preference is an error -- silently
    /// running a coding task on a summarizer is worse than refusing to start.
    pub fn resolve(&self, name: Option<&str>, role: Option<&ModelRole>) -> Result<Arc<dyn Brain>> {
        if let Some(name) = name.map(str::trim).filter(|n| !n.is_empty()) {
            return self
                .by_name(name)
                .ok_or_else(|| MinionError::Config(format!("unknown model `{name}`")));
        }
        if let Some(role) = role {
            return self
                .for_role(role)
                .ok_or_else(|| MinionError::Config(format!("no model serves role `{role}`")));
        }
        Ok(self.default_brain())
    }

    /// Configured model names, sorted.
    pub fn names(&self) -> Vec<&str> {
        self.brains.keys().map(String::as_str).collect()
    }

    /// Human- and machine-readable catalogue, surfaced by `minion check` and
    /// the describe endpoint so an operator can audit routing without reading
    /// the config file on the box.
    pub fn describe(&self) -> serde_json::Value {
        serde_json::Value::Array(
            self.catalogue
                .iter()
                .map(|entry| {
                    serde_json::json!({
                        "name": entry.name,
                        "model": entry.model,
                        "roles": entry.roles.iter().map(ModelRole::as_str).collect::<Vec<_>>(),
                        "description": entry.description,
                        "fallback": entry.fallback,
                        "default": entry.name == self.default_name,
                    })
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    /// F5: one client, shared. Built per test rather than once, because a
    /// `reqwest::Client` holds a connection pool and tests must not share
    /// sockets -- but every model *within* one test shares one, which is the
    /// property being exercised.
    fn http() -> reqwest::Client {
        super::shared_http_client(30)
    }

    use super::*;

    fn config() -> LlmConfig {
        LlmConfig {
            api_key: "sk-test".into(),
            ..Default::default()
        }
    }

    #[test]
    fn missing_api_key_fails_fast_at_construction() {
        // Better to fail at boot than to surface a 401 on the first Kafka
        // message an hour after deploy.
        let mut cfg = config();
        cfg.api_key = "  ".into();
        let err = build_brain(&cfg, &http()).err().expect("empty key must be rejected");
        assert!(err.to_string().contains("api_key"));
    }

    #[test]
    fn primary_model_is_used_as_the_brain_name() {
        let mut cfg = config();
        cfg.primary_model = "deepseek-chat".into();
        cfg.fallback_enabled = false;
        let brain = build_brain(&cfg, &http()).expect("builds");
        assert_eq!(brain.model_name(), "deepseek-chat");
    }

    #[test]
    fn fallback_is_skipped_when_both_models_are_identical() {
        // Wrapping a model in a fallback to itself would double every outage's
        // latency for no benefit.
        let mut cfg = config();
        cfg.primary_model = "same".into();
        cfg.fast_model = "same".into();
        let brain = build_brain(&cfg, &http()).expect("builds");
        assert_eq!(brain.model_name(), "same");
    }

    #[test]
    fn custom_base_url_is_accepted_for_openai_compatible_servers() {
        let mut cfg = config();
        cfg.base_url = "http://vllm.internal:8000/v1".into();
        cfg.primary_model = "qwen3-32b".into();
        assert!(build_brain(&cfg, &http()).is_ok());
    }

    fn catalogue(models: serde_json::Value) -> Config {
        let mut config = Config::default();
        config.llm.api_key = "sk-shared".into();
        config.models = serde_json::from_value(models).expect("valid models");
        config.validate().expect("valid config");
        config
    }

    #[test]
    fn the_registry_routes_by_role() {
        let config = catalogue(serde_json::json!([
            {"name": "planner", "model": "big", "roles": ["default", "planning"]},
            {"name": "cheap", "model": "small", "roles": ["summary", "fast"]},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        assert_eq!(
            registry
                .for_role(&ModelRole::new("planning"))
                .unwrap()
                .model_name(),
            "big"
        );
        assert_eq!(
            registry
                .for_role(&ModelRole::new("summary"))
                .unwrap()
                .model_name(),
            "small"
        );
        assert!(registry.for_role(&ModelRole::new("vision")).is_none());
    }

    #[test]
    fn each_model_may_have_its_own_endpoint_and_credential() {
        // The whole point of a catalogue: a local summarizer next to a hosted
        // planner, without one config leaking into the other.
        let config = catalogue(serde_json::json!([
            {"name": "hosted", "model": "gpt-5.2", "roles": ["default"]},
            {"name": "local", "model": "qwen3-32b", "roles": ["summary"],
             "base_url": "http://vllm:8000/v1", "api_key": "local-key"},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");
        assert_eq!(registry.names(), vec!["hosted", "local"]);

        let described = registry.describe();
        assert_eq!(described[1]["name"], "local");
        assert_eq!(described[1]["roles"][0], "summary");
    }

    #[test]
    fn a_model_without_any_key_anywhere_fails_at_boot() {
        let mut config = Config::default();
        config.llm.api_key = String::new();
        config.models = serde_json::from_value(serde_json::json!([
            {"name": "orphan", "model": "m", "roles": ["default"]}
        ]))
        .unwrap();

        let err = ModelRegistry::build(&config, &http()).expect_err("no credential");
        assert!(err.to_string().contains("api key"), "{err}");
    }

    #[test]
    fn an_explicit_model_name_wins_over_a_role() {
        let config = catalogue(serde_json::json!([
            {"name": "planner", "model": "big", "roles": ["default", "planning"]},
            {"name": "cheap", "model": "small", "roles": ["summary"]},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        let brain = registry
            .resolve(Some("cheap"), Some(&ModelRole::new("planning")))
            .expect("resolves");
        assert_eq!(brain.model_name(), "small");
    }

    #[test]
    fn resolving_falls_through_name_then_role_then_default() {
        let config = catalogue(serde_json::json!([
            {"name": "planner", "model": "big", "roles": ["default", "planning"]},
            {"name": "cheap", "model": "small", "roles": ["summary"]},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        assert_eq!(
            registry
                .resolve(None, Some(&ModelRole::new("summary")))
                .unwrap()
                .model_name(),
            "small"
        );
        assert_eq!(registry.resolve(None, None).unwrap().model_name(), "big");
    }

    #[test]
    fn an_unknown_explicit_preference_is_an_error_not_a_silent_default() {
        // Running a coding task on a summarizer because of a typo is worse
        // than refusing to start.
        let config = catalogue(serde_json::json!([
            {"name": "planner", "model": "big", "roles": ["default"]}
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        assert!(registry.resolve(Some("ghost"), None).is_err());
        assert!(
            registry
                .resolve(None, Some(&ModelRole::new("vision")))
                .is_err()
        );
    }

    #[test]
    fn the_first_model_declared_for_a_role_wins() {
        let config = catalogue(serde_json::json!([
            {"name": "first", "model": "a", "roles": ["coding"]},
            {"name": "second", "model": "b", "roles": ["coding"]},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");
        assert_eq!(
            registry
                .for_role(&ModelRole::new("coding"))
                .unwrap()
                .model_name(),
            "a"
        );
    }

    #[test]
    fn with_no_default_role_the_first_model_is_the_default() {
        let config = catalogue(serde_json::json!([
            {"name": "only", "model": "a", "roles": ["coding"]}
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");
        assert_eq!(registry.default_brain().model_name(), "a");
    }

    #[test]
    fn a_fallback_chain_is_wired_from_configuration() {
        let config = catalogue(serde_json::json!([
            {"name": "primary", "model": "big", "roles": ["default"], "fallback": "backup"},
            {"name": "backup", "model": "small", "roles": ["fast"]},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");
        // The wrapper reports the primary's name; the fallback is invisible
        // until the primary actually fails.
        assert_eq!(registry.by_name("primary").unwrap().model_name(), "big");
    }

    #[test]
    fn a_fallback_cycle_is_rejected() {
        // Config validation catches self-reference; a two-hop loop has to be
        // caught here, or an outage would spin between two dead endpoints.
        let mut config = Config::default();
        config.llm.api_key = "sk-test".into();
        config.models = serde_json::from_value(serde_json::json!([
            {"name": "a", "model": "ma", "roles": ["default"], "fallback": "b"},
            {"name": "b", "model": "mb", "fallback": "a"},
        ]))
        .unwrap();

        let err = ModelRegistry::build(&config, &http()).expect_err("cycle");
        assert!(err.to_string().contains("cycle"), "{err}");
    }

    #[test]
    fn a_legacy_single_model_config_still_produces_a_registry() {
        // No `[[models]]` block at all -- the shape every existing deployment
        // has on disk today.
        let mut config = Config::default();
        config.llm.api_key = "sk-test".into();
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        assert_eq!(registry.names(), vec!["fast", "primary"]);
        assert_eq!(
            registry.default_brain().model_name(),
            config.llm.primary_model
        );
        assert_eq!(
            registry
                .for_role(&ModelRole::new("summary"))
                .unwrap()
                .model_name(),
            config.llm.fast_model
        );
    }

    #[tokio::test]
    async fn models_behind_one_endpoint_share_a_circuit_breaker() {
        // A gateway outage is one failure, not one per model: rediscovering it
        // per model would multiply the stall.
        let config = catalogue(serde_json::json!([
            {"name": "big", "model": "a", "roles": ["default"]},
            {"name": "small", "model": "b", "roles": ["fast"]},
            {"name": "local", "model": "c", "base_url": "http://vllm:8000/v1"},
        ]));
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        let big = registry.breaker_for("big").expect("has a breaker");
        let small = registry.breaker_for("small").expect("has a breaker");
        let local = registry.breaker_for("local").expect("has a breaker");

        assert!(Arc::ptr_eq(big, small), "same endpoint, same breaker");
        assert!(
            !Arc::ptr_eq(big, local),
            "a separate endpoint fails separately"
        );
    }

    #[tokio::test]
    async fn every_model_is_wrapped_so_no_call_can_hang() {
        // The registry is the only path production code takes to a model, so
        // resilience has to be applied here rather than left to callers.
        let mut config = catalogue(serde_json::json!([
            {"name": "only", "model": "m", "roles": ["default"]}
        ]));
        config.resilience.breaker_threshold = 1;
        let registry = ModelRegistry::build(&config, &http()).expect("builds");

        let breaker = registry.breaker_for("only").expect("breaker");
        assert_eq!(
            breaker.state(),
            crate::llm::resilient::BreakerState::Closed
        );
        breaker.record_failure();
        assert_eq!(
            breaker.state(),
            crate::llm::resilient::BreakerState::Open,
            "the registry's breaker is live, not decorative"
        );
    }

    #[test]
    fn responses_provider_builds() {
        let mut cfg = config();
        cfg.provider = Provider::OpenAiResponses;
        cfg.base_url = "https://api.openai.com/v1".into();
        assert!(build_brain(&cfg, &http()).is_ok());
    }
}
