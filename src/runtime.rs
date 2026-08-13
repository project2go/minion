//! Process-wide wiring shared by every trigger.
//!
//! Built exactly once at startup. All four entrypoints (CLI, Kafka, REST, Cron)
//! share the same [`ReactLoop`], the same connection pools, and the same
//! producer -- so adding a trigger costs no extra sockets, and a single
//! `Arc` clone is all a new task needs.

use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::Config;
use crate::error::Result;
use crate::llm::ReactLoop;
use crate::llm::models::build_brain;
use crate::monitor::HealthState;
use crate::tools::file::FileTool;
use crate::tools::http::HttpTool;
use crate::tools::kafka::{EventPublisher, KafkaTool, RdKafkaPublisher};
use crate::tools::mcp;
use crate::tools::registry::ToolRegistry;
use crate::tools::sql::SqlTool;

/// Everything the running process needs, assembled once.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub agent: ReactLoop,
    pub health: Arc<HealthState>,
    /// Shared producer, used by both the Kafka trigger and the publish tool.
    pub publisher: Option<Arc<dyn EventPublisher>>,
    /// Cancelled on SIGINT/SIGTERM; every long-running task selects on it.
    pub shutdown: CancellationToken,
    /// Live MCP sessions. Held only to keep the child processes/sessions
    /// alive -- dropping this would silently break every MCP tool.
    _mcp_peers: Arc<Vec<mcp::McpPeer>>,
}

impl AppState {
    /// Wire up the whole runtime from configuration.
    ///
    /// Tools degrade individually: a database that is down means no `sql_query`
    /// tool, not a dead agent. The LLM client is the one hard requirement,
    /// because without it there is no agent at all.
    pub async fn build(config: Config) -> Result<Self> {
        let config = Arc::new(config);
        let health = HealthState::new(&config.service_name);
        let shutdown = CancellationToken::new();

        let mut registry = ToolRegistry::new();

        // --- http ---------------------------------------------------------
        match HttpTool::new(
            config.tools.http_allowed_hosts.clone(),
            config.tools.http_timeout_secs,
        ) {
            Ok(tool) => {
                registry.register(tool);
            }
            Err(error) => warn!(%error, "http_request tool unavailable"),
        }

        // --- file ---------------------------------------------------------
        // Create the sandbox root up front so `resolve` has something to
        // canonicalize against, and so a misconfigured root fails loudly here.
        if let Err(error) = tokio::fs::create_dir_all(&config.tools.file_root).await {
            warn!(root = %config.tools.file_root, %error, "could not create sandbox root");
        }
        registry.register(FileTool::new(
            &config.tools.file_root,
            config.tools.file_write_enabled,
            config.tools.max_file_bytes,
        ));

        // --- sql ----------------------------------------------------------
        if !config.tools.database_url.trim().is_empty() {
            match SqlTool::connect(&config.tools.database_url, config.tools.sql_max_rows).await {
                Ok(tool) => {
                    registry.register(tool);
                }
                Err(error) => warn!(%error, "sql_query tool unavailable"),
            }
        }

        // --- kafka --------------------------------------------------------
        // One producer serves the publish tool, the result publisher, and the
        // heartbeat.
        let publisher: Option<Arc<dyn EventPublisher>> =
            if config.kafka.enabled || config.kafka.publish_heartbeat {
                match RdKafkaPublisher::new(&config.kafka) {
                    Ok(producer) => Some(Arc::new(producer)),
                    Err(error) => {
                        warn!(%error, "kafka producer unavailable");
                        None
                    }
                }
            } else {
                None
            };

        if let Some(publisher) = &publisher {
            registry.register(KafkaTool::new(Arc::clone(publisher), Vec::new()));
        }

        // --- mcp ----------------------------------------------------------
        let mcp_peers = mcp::register_all(&mut registry, &config.tools.mcp_servers).await;

        info!(tools = ?registry.names(), "tool registry assembled");

        // --- brain --------------------------------------------------------
        let brain = build_brain(&config.llm)?;
        let agent = ReactLoop::new(brain, Arc::new(registry), config.llm.max_turns)
            .with_preamble(&config.llm.system_prompt)
            .with_temperature(Some(config.llm.temperature))
            .with_max_tokens(config.llm.max_tokens);

        Ok(Self {
            config,
            agent,
            health,
            publisher,
            shutdown,
            _mcp_peers: Arc::new(mcp_peers),
        })
    }
}

#[cfg(test)]
impl AppState {
    /// Build a state backed by a scripted brain and an empty toolbelt.
    ///
    /// Lets the trigger tests exercise real axum routing and real Kafka
    /// message handling with no provider, broker, or database in sight.
    pub fn for_test(brain: Arc<dyn crate::llm::engine::Brain>) -> Self {
        Self::for_test_with_tools(brain, ToolRegistry::new())
    }

    pub fn for_test_with_tools(
        brain: Arc<dyn crate::llm::engine::Brain>,
        registry: ToolRegistry,
    ) -> Self {
        let config = Arc::new(Config::default());
        let health = HealthState::new(&config.service_name);
        health.set_ready();
        let agent = ReactLoop::new(brain, Arc::new(registry), config.llm.max_turns);

        Self {
            config,
            agent,
            health,
            publisher: None,
            shutdown: CancellationToken::new(),
            _mcp_peers: Arc::new(Vec::new()),
        }
    }

    /// Same, but with a publisher attached so result-publishing can be asserted.
    pub fn for_test_with_publisher(
        brain: Arc<dyn crate::llm::engine::Brain>,
        publisher: Arc<dyn EventPublisher>,
    ) -> Self {
        let mut state = Self::for_test(brain);
        state.publisher = Some(publisher);
        state
    }
}
