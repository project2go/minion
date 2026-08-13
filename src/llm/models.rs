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

use std::sync::Arc;

use rig_core::client::completion::CompletionClient;
use rig_core::providers::openai;

use crate::config::{LlmConfig, Provider};
use crate::error::{MinionError, Result};
use crate::llm::engine::{Brain, FallbackBrain, RigBrain};

/// Build a [`Brain`] for one named model using the configured provider.
pub fn build_model(config: &LlmConfig, model_name: &str) -> Result<Arc<dyn Brain>> {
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
pub fn build_brain(config: &LlmConfig) -> Result<Arc<dyn Brain>> {
    let primary = build_model(config, &config.primary_model)?;

    if !config.fallback_enabled || config.fast_model == config.primary_model {
        return Ok(primary);
    }

    let fallback = build_model(config, &config.fast_model)?;
    Ok(Arc::new(FallbackBrain::new(primary, fallback)))
}

/// Build only the fast model, for tasks explicitly flagged as simple.
pub fn build_fast_brain(config: &LlmConfig) -> Result<Arc<dyn Brain>> {
    build_model(config, &config.fast_model)
}

#[cfg(test)]
mod tests {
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
        let err = build_brain(&cfg).err().expect("empty key must be rejected");
        assert!(err.to_string().contains("api_key"));
    }

    #[test]
    fn primary_model_is_used_as_the_brain_name() {
        let mut cfg = config();
        cfg.primary_model = "deepseek-chat".into();
        cfg.fallback_enabled = false;
        let brain = build_brain(&cfg).expect("builds");
        assert_eq!(brain.model_name(), "deepseek-chat");
    }

    #[test]
    fn fallback_is_skipped_when_both_models_are_identical() {
        // Wrapping a model in a fallback to itself would double every outage's
        // latency for no benefit.
        let mut cfg = config();
        cfg.primary_model = "same".into();
        cfg.fast_model = "same".into();
        let brain = build_brain(&cfg).expect("builds");
        assert_eq!(brain.model_name(), "same");
    }

    #[test]
    fn custom_base_url_is_accepted_for_openai_compatible_servers() {
        let mut cfg = config();
        cfg.base_url = "http://vllm.internal:8000/v1".into();
        cfg.primary_model = "qwen3-32b".into();
        assert!(build_brain(&cfg).is_ok());
    }

    #[test]
    fn responses_provider_builds() {
        let mut cfg = config();
        cfg.provider = Provider::OpenAiResponses;
        cfg.base_url = "https://api.openai.com/v1".into();
        assert!(build_brain(&cfg).is_ok());
    }
}
