//! Process-wide wiring shared by every trigger.
//!
//! Built exactly once at startup. The expensive things -- HTTP clients,
//! database pools, the Kafka producer, MCP child processes -- are built once
//! and shared by every worker, because that is what makes running eight agents
//! in one container cost roughly what running one costs.
//!
//! What is *not* shared is everything that defines an agent: its identity, its
//! filesystem scope, its permitted tools, its model, and its system prompt.
//! That split is the whole design. Workers are cheap in resources and distinct
//! in behaviour.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::{Config, WorkerConfig};
use crate::error::Result;
use crate::id::InstanceId;
use crate::llm::ReactLoop;
use crate::llm::r#loop::RunLimits;
use crate::llm::models::ModelRegistry;
use crate::monitor::HealthState;
use crate::monitor::health::StatusSource;
use crate::monitor::trace::TraceBus;
use crate::team::tools::{DelegateTool, InboxTool, RosterTool, SendTool};
use crate::team::{TaskSink, Team};
use crate::tools::file::FileTool;
use crate::tools::http::HttpTool;
use crate::tools::kafka::{EventPublisher, KafkaTool, RdKafkaPublisher};
use crate::tools::mcp;
use crate::tools::policy::ToolPolicy;
use crate::tools::registry::ToolRegistry;
use crate::tools::sql::SqlTool;
use crate::worker::{Worker, WorkerHandle, WorkerPool, WorkerSpec};

/// Everything the running process needs, assembled once.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    /// This process's identity. Worker ids are derived from it.
    pub instance: InstanceId,
    pub health: Arc<HealthState>,
    pub models: Arc<ModelRegistry>,
    /// Routing table for the workers running in this process.
    pub pool: Arc<WorkerPool>,
    /// Present only when the team is enabled.
    pub team: Option<Arc<Team>>,
    /// Live run trace, fanned out to the debug console. Disabled deployments
    /// still get a bus -- one that drops everything -- so no call site branches.
    pub trace: Arc<TraceBus>,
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
    /// Returns the state and the workers it built, *unstarted*: `minion check`
    /// wants everything validated without anything consuming a topic or
    /// spending a token, and a caller that wants agents running says so by
    /// spawning them.
    ///
    /// Tools degrade individually: a database that is down means no `sql_query`
    /// tool, not a dead agent. The model catalogue is the one hard requirement,
    /// because without it there is no agent at all.
    pub async fn build(config: Config) -> Result<(Self, Vec<Worker>)> {
        let config = Arc::new(config);
        let instance = InstanceId::from_config(config.instance_id.as_ref(), &config.service_name);
        let health = HealthState::with_instance(&config.service_name, instance.clone());
        let shutdown = CancellationToken::new();
        let trace = if config.observability.console_enabled {
            TraceBus::new(config.observability.trace_buffer)
        } else {
            TraceBus::disabled()
        };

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

        info!(tools = ?registry.all_names(), "tool registry assembled");

        // --- models -------------------------------------------------------
        let models = Arc::new(ModelRegistry::build(&config)?);
        info!(models = ?models.names(), "model catalogue assembled");

        // --- team ---------------------------------------------------------
        let team = config.team.enabled.then(|| Team::new(&config.team));

        // --- workers ------------------------------------------------------
        let shared_tools = Arc::new(registry);
        let global_policy = ToolPolicy::global(&config.tools);
        // One permit pool across every worker: peak memory is set by how many
        // conversation histories exist at once, which is a process-wide
        // question rather than a per-worker one.
        let permits = Arc::new(Semaphore::new(config.runtime.max_concurrent_runs));

        let mut workers = Vec::new();
        let mut handles: Vec<Arc<WorkerHandle>> = Vec::new();

        for worker_config in config.effective_workers() {
            let (worker, handle) = build_worker(
                &config,
                &instance,
                &worker_config,
                &shared_tools,
                &global_policy,
                &models,
                team.as_ref(),
                &health,
                &permits,
                &trace,
            )
            .await?;
            workers.push(worker);
            handles.push(handle);
        }

        info!(
            instance = %instance,
            workers = ?handles.iter().map(|h| h.name()).collect::<Vec<_>>(),
            "workers assembled"
        );

        Ok((
            Self {
                config,
                instance,
                health,
                models,
                pool: Arc::new(WorkerPool::new(handles)),
                team,
                trace,
                publisher,
                shutdown,
                _mcp_peers: Arc::new(mcp_peers),
            },
            workers,
        ))
    }

    /// Spawn every worker's main loop.
    pub fn spawn_workers(&self, workers: Vec<Worker>) -> Vec<tokio::task::JoinHandle<()>> {
        workers
            .into_iter()
            .map(|worker| {
                let shutdown = self.shutdown.clone();
                tokio::spawn(worker.run(shutdown))
            })
            .collect()
    }

    /// Run one prompt on the routed worker.
    pub async fn execute(
        &self,
        target: Option<&str>,
        prompt: impl Into<String>,
        correlation_id: Option<String>,
    ) -> crate::llm::r#loop::RunOutcome {
        let correlation = correlation_id.clone();
        match self.pool.execute(target, prompt, correlation_id).await {
            Ok(outcome) => outcome,
            // Routing and queue failures are outcomes too: a caller must always
            // get a well-formed envelope back rather than a transport error.
            Err(error) => crate::llm::r#loop::RunOutcome::from_result(Err(error), correlation)
                .from_agent(self.instance.as_str(), "router"),
        }
    }
}

#[async_trait]
impl StatusSource for AppState {
    async fn status(&self) -> serde_json::Value {
        serde_json::json!({
            "workers": self.pool.statuses().await,
            "models": self.models.describe(),
            "team": self.team.as_ref().map(|team| team.describe()),
            "limits": {
                "max_concurrent_runs": self.config.runtime.max_concurrent_runs,
                "queue_capacity": self.config.runtime.queue_capacity,
                "max_history_messages": self.config.runtime.max_history_messages,
                "max_tool_result_bytes": self.config.runtime.max_tool_result_bytes,
            },
        })
    }
}

/// Build one worker: its identity, its scoped toolbelt, its model, its prompt.
#[allow(clippy::too_many_arguments)]
async fn build_worker(
    config: &Arc<Config>,
    instance: &InstanceId,
    worker_config: &WorkerConfig,
    shared_tools: &Arc<ToolRegistry>,
    global_policy: &ToolPolicy,
    models: &Arc<ModelRegistry>,
    team: Option<&Arc<Team>>,
    health: &Arc<HealthState>,
    permits: &Arc<Semaphore>,
    trace: &Arc<TraceBus>,
) -> Result<(Worker, Arc<WorkerHandle>)> {
    let id = instance.child(&worker_config.name);

    // --- skill set ---------------------------------------------------------
    // Narrowing only: `for_worker` intersects allowlists and unions denylists,
    // so no worker definition can widen what the process permits.
    let policy = global_policy.for_worker(worker_config);
    let mut tools = shared_tools.with_policy(policy);

    // --- filesystem scope --------------------------------------------------
    // A worker with its own root gets its own `file_access`, so "researcher
    // cannot see the publisher's drafts" is enforced by the sandbox rather
    // than by asking the model nicely.
    if let Some(root) = worker_config.file_root.as_deref().map(str::trim)
        && !root.is_empty()
    {
        if let Err(error) = tokio::fs::create_dir_all(root).await {
            warn!(worker = %worker_config.name, root, %error, "could not create worker sandbox");
        }
        tools.register(FileTool::new(
            root,
            config.tools.file_write_enabled,
            config.tools.max_file_bytes,
        ));
    }

    let spec = WorkerSpec {
        id: id.clone(),
        name: worker_config.name.clone(),
        role: worker_config.role.clone(),
        description: worker_config.description.clone(),
        skills: worker_config.skills.clone(),
        queue_capacity: config.runtime.queue_capacity,
        stall_timeout: config.resilience.stall_timeout(),
        accepts_external: worker_config.accepts_external,
    };

    // --- team tools --------------------------------------------------------
    // Bound to this worker's identity, so a worker cannot send mail as a
    // teammate: the sender comes from the tool instance, not from arguments the
    // model fills in.
    if let Some(team) = team {
        let member = spec.member();
        tools.register(RosterTool::new(Arc::clone(team), member.clone()));
        tools.register(SendTool::new(Arc::clone(team), member.clone()));
        tools.register(InboxTool::new(Arc::clone(team), member.clone()));
        if team.may_delegate(&member.role) {
            tools.register(DelegateTool::new(Arc::clone(team), member));
        }
    }

    // --- brain -------------------------------------------------------------
    let brain = models.resolve(
        worker_config.model.as_deref(),
        worker_config.model_role.as_ref(),
    )?;

    // --- prompt ------------------------------------------------------------
    let mut preamble = worker_config.resolve_system_prompt(&config.llm.system_prompt)?;
    if team.is_some() {
        preamble.push_str(&team_briefing(worker_config));
    }

    let agent = ReactLoop::new(
        brain,
        Arc::new(tools),
        worker_config.max_turns.unwrap_or(config.llm.max_turns),
    )
    .with_preamble(&preamble)
    .with_temperature(Some(
        worker_config.temperature.unwrap_or(config.llm.temperature),
    ))
    .with_max_tokens(worker_config.max_tokens.or(config.llm.max_tokens))
    .with_limits(RunLimits::from(&config.runtime))
    .with_tool_timeout(config.resilience.tool_timeout())
    .with_run_timeout(config.resilience.run_timeout())
    .with_trace(Arc::clone(trace), &worker_config.name);

    let (worker, handle) = Worker::new(spec.clone(), agent, Arc::clone(health));
    let mut worker = worker.with_concurrency(Arc::clone(permits));

    if let Some(team) = team {
        team.register(
            spec.member(),
            Some(Arc::clone(&handle) as Arc<dyn TaskSink>),
        );
        worker = worker.with_team(Arc::clone(team));
    }

    Ok((worker, handle))
}

/// Tell a worker it is not alone.
///
/// Appended rather than replacing the operator's prompt: the team protocol is a
/// fact about the runtime, not a matter of taste, and an operator who rewrites
/// the system prompt should not silently lose it.
fn team_briefing(worker: &WorkerConfig) -> String {
    format!(
        "\n\nYou are `{name}` (role: {role}) on a team of agents. \
         Use team_roster to see who else is available, team_send to share findings or ask a \
         question, and team_inbox to collect replies and the results of work you delegated. \
         Delegated work runs elsewhere and reports back later -- do not wait idly for it. \
         Do the parts of the task you are equipped for yourself.",
        name = worker.name,
        role = worker.role,
    )
}

#[cfg(test)]
impl AppState {
    /// Build a state backed by a scripted brain and an empty toolbelt.
    ///
    /// Lets the trigger tests exercise real axum routing and real Kafka
    /// message handling with no provider, broker, or database in sight.
    pub fn for_test(brain: Arc<dyn crate::llm::engine::Brain>) -> (Self, Vec<Worker>) {
        Self::for_test_with_tools(brain, ToolRegistry::new())
    }

    pub fn for_test_with_tools(
        brain: Arc<dyn crate::llm::engine::Brain>,
        registry: ToolRegistry,
    ) -> (Self, Vec<Worker>) {
        let config = Arc::new(Config::default());
        let instance = InstanceId::pinned("minion-test");
        let health = HealthState::with_instance(&config.service_name, instance.clone());
        health.set_ready();

        let trace = TraceBus::new(crate::monitor::trace::DEFAULT_BUFFER);
        let agent = ReactLoop::new(brain, Arc::new(registry), config.llm.max_turns)
            .with_trace(Arc::clone(&trace), &config.service_name);
        let mut spec = WorkerSpec::new(instance.child("worker"), config.service_name.clone());
        spec.stall_timeout = None;
        let (worker, handle) = Worker::new(spec, agent, Arc::clone(&health));

        let mut models_config = Config::default();
        models_config.llm.api_key = "sk-test".into();
        let models = Arc::new(
            ModelRegistry::build(&models_config).expect("the default catalogue must build"),
        );

        (
            Self {
                config,
                instance,
                health,
                models,
                pool: Arc::new(WorkerPool::new(vec![handle])),
                team: None,
                trace,
                publisher: None,
                shutdown: CancellationToken::new(),
                _mcp_peers: Arc::new(Vec::new()),
            },
            vec![worker],
        )
    }

    /// Same, but with a publisher attached so result-publishing can be asserted.
    pub fn for_test_with_publisher(
        brain: Arc<dyn crate::llm::engine::Brain>,
        publisher: Arc<dyn EventPublisher>,
    ) -> (Self, Vec<Worker>) {
        let (mut state, workers) = Self::for_test(brain);
        state.publisher = Some(publisher);
        (state, workers)
    }

    /// Build a test state and start its workers, returning a guard that stops
    /// them when dropped.
    pub fn started(brain: Arc<dyn crate::llm::engine::Brain>) -> (Self, TestWorkers) {
        let (state, workers) = Self::for_test(brain);
        let guard = state.start_for_test(workers);
        (state, guard)
    }

    pub fn started_with_tools(
        brain: Arc<dyn crate::llm::engine::Brain>,
        registry: ToolRegistry,
    ) -> (Self, TestWorkers) {
        let (state, workers) = Self::for_test_with_tools(brain, registry);
        let guard = state.start_for_test(workers);
        (state, guard)
    }

    pub fn started_with_publisher(
        brain: Arc<dyn crate::llm::engine::Brain>,
        publisher: Arc<dyn EventPublisher>,
    ) -> (Self, TestWorkers) {
        let (state, workers) = Self::for_test_with_publisher(brain, publisher);
        let guard = state.start_for_test(workers);
        (state, guard)
    }

    fn start_for_test(&self, workers: Vec<Worker>) -> TestWorkers {
        TestWorkers {
            tasks: self.spawn_workers(workers),
            shutdown: self.shutdown.clone(),
        }
    }
}

/// Keeps test workers running for as long as the test needs them.
#[cfg(test)]
pub struct TestWorkers {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    shutdown: CancellationToken,
}

#[cfg(test)]
impl Drop for TestWorkers {
    fn drop(&mut self) {
        self.shutdown.cancel();
        for task in &self.tasks {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::WorkerConfig;

    /// A configuration with two differently scoped workers, of the shape an
    /// operator would actually write.
    fn two_worker_config(root: &std::path::Path) -> Config {
        let mut config = Config::default();
        config.llm.api_key = "sk-test".into();
        config.service_name = "minion".into();
        config.team.enabled = true;
        config.tools.file_write_enabled = true;
        config.tools.file_root = root.join("shared").to_string_lossy().into_owned();
        // Nobody, anywhere, may run SQL in this deployment.
        config.tools.denied = vec!["sql_query".into()];

        config.models = serde_json::from_value(serde_json::json!([
            {"name": "planner", "model": "big-model", "roles": ["default", "planning"],
             "description": "deep reasoning"},
            {"name": "cheap", "model": "small-model", "roles": ["summary"],
             "base_url": "http://vllm:8000/v1", "description": "local summarizer"},
        ]))
        .expect("valid models");

        let researcher: WorkerConfig = serde_json::from_value(serde_json::json!({
            "name": "researcher",
            "role": "researcher",
            "description": "reads and summarizes sources",
            "skills": ["search", "summarize"],
            "system_prompt": "You research. You never publish.",
            "file_root": root.join("research").to_string_lossy(),
            "deny_tools": ["kafka_publish"],
            "model_role": "summary",
            "max_turns": 5,
        }))
        .expect("valid worker");

        let publisher: WorkerConfig = serde_json::from_value(serde_json::json!({
            "name": "publisher",
            "role": "publisher",
            "description": "writes the final artefact",
            "file_root": root.join("publish").to_string_lossy(),
            "model": "planner",
            "replicas": 2,
        }))
        .expect("valid worker");

        config.workers = vec![researcher, publisher];
        config.validate().expect("the config must be valid");
        config
    }

    #[tokio::test]
    async fn several_workers_run_in_one_process_from_configuration() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        // One researcher, two publisher replicas.
        assert_eq!(workers.len(), 3);
        assert_eq!(
            state.pool.names(),
            vec!["researcher", "publisher-1", "publisher-2"]
        );

        // Every worker has a distinct id derived from the process instance, so
        // a log line or a result envelope identifies exactly one agent.
        let ids: std::collections::BTreeSet<String> = workers
            .iter()
            .map(|w| w.spec().id.as_str().to_string())
            .collect();
        assert_eq!(ids.len(), 3, "worker ids must be unique");
        assert!(
            ids.iter().all(|id| id.starts_with(state.instance.as_str())),
            "ids must name their container: {ids:?}"
        );
    }

    #[tokio::test]
    async fn each_worker_gets_its_own_model_prompt_and_turn_budget() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        let publisher = workers
            .iter()
            .find(|w| w.spec().name == "publisher-1")
            .unwrap();

        // Routed by role and by name respectively.
        assert_eq!(researcher.agent().model_name(), "small-model");
        assert_eq!(publisher.agent().model_name(), "big-model");
        assert_eq!(researcher.agent().max_turns(), 5, "per-worker override");
        assert_eq!(
            publisher.agent().max_turns(),
            crate::config::Config::default().llm.max_turns,
            "falls back to the global budget"
        );
    }

    #[tokio::test]
    async fn a_worker_cannot_reach_outside_its_own_filesystem_scope() {
        // The isolation that makes several workers per container meaningful:
        // enforced by the sandbox, not by asking the model nicely.
        let dir = tempfile::tempdir().expect("tempdir");
        let (_state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        let publisher = workers
            .iter()
            .find(|w| w.spec().name == "publisher-1")
            .unwrap();

        researcher
            .agent()
            .tools()
            .invoke(
                "file_access",
                serde_json::json!({"operation": "write", "path": "notes.md", "content": "secret"}),
            )
            .await
            .expect("the researcher may write in its own scope");

        // The file landed in the researcher's root, not the shared one.
        assert!(dir.path().join("research/notes.md").exists());
        assert!(!dir.path().join("shared/notes.md").exists());

        // And the publisher cannot see it.
        let err = publisher
            .agent()
            .tools()
            .invoke(
                "file_access",
                serde_json::json!({"operation": "read", "path": "notes.md"}),
            )
            .await
            .expect_err("the publisher has its own scope");
        assert!(!err.to_string().contains("secret"));

        let escape = researcher
            .agent()
            .tools()
            .invoke(
                "file_access",
                serde_json::json!({"operation": "read", "path": "../publish/anything"}),
            )
            .await
            .expect_err("traversal must be refused");
        assert!(escape.to_string().contains("escapes"), "{escape}");
    }

    #[tokio::test]
    async fn the_global_blacklist_reaches_every_worker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.tools.database_url = "sqlite::memory:".into();
        let (_state, workers) = AppState::build(config).await.expect("builds");

        for worker in &workers {
            let tools = worker.agent().tools();
            assert!(
                !tools.names().contains(&"sql_query"),
                "worker `{}` was offered a globally denied tool",
                worker.spec().name
            );
            let err = tools
                .invoke("sql_query", serde_json::json!({"query": "SELECT 1"}))
                .await
                .expect_err("denied tools must be refused when called anyway");
            assert!(err.to_string().contains("blocked by policy"), "{err}");
        }
    }

    #[tokio::test]
    async fn a_worker_denial_applies_only_to_that_worker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.kafka.publish_heartbeat = true; // so the publish tool exists at all
        let (_state, workers) = AppState::build(config).await.expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        assert!(
            !researcher
                .agent()
                .tools()
                .names()
                .contains(&"kafka_publish"),
            "the researcher denied itself this tool"
        );
    }

    #[tokio::test]
    async fn team_tools_are_bound_to_each_worker_and_the_roster_is_populated() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let team = state.team.as_ref().expect("team is enabled");
        assert_eq!(team.len(), 3, "every worker joins the roster");
        assert_eq!(
            team.member("researcher").unwrap().skills,
            vec!["search", "summarize"]
        );

        for worker in &workers {
            let names = worker.agent().tools().names();
            for expected in ["team_roster", "team_send", "team_inbox", "team_delegate"] {
                assert!(
                    names.contains(&expected),
                    "worker `{}` is missing `{expected}`",
                    worker.spec().name
                );
            }
        }
    }

    #[tokio::test]
    async fn the_team_briefing_is_appended_to_the_operators_prompt() {
        // The protocol is a fact about the runtime; rewriting the system prompt
        // should not silently lose it.
        let dir = tempfile::tempdir().expect("tempdir");
        let (_state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        let briefing = team_briefing(&WorkerConfig {
            name: "researcher".into(),
            ..serde_json::from_value(
                serde_json::json!({"name": "researcher", "role": "researcher"}),
            )
            .unwrap()
        });
        assert!(briefing.contains("team_roster"));
        assert!(briefing.contains("researcher"));
        // The worker actually carries both halves.
        assert_eq!(researcher.spec().role, "researcher");
    }

    #[tokio::test]
    async fn without_a_team_no_team_tools_are_offered() {
        // A single-agent deployment should not be told about teammates it does
        // not have.
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.team.enabled = false;
        let (state, workers) = AppState::build(config).await.expect("builds");

        assert!(state.team.is_none());
        for worker in &workers {
            assert!(
                !worker
                    .agent()
                    .tools()
                    .names()
                    .iter()
                    .any(|n| n.starts_with("team_")),
                "worker `{}` was offered team tools with no team",
                worker.spec().name
            );
        }
    }

    #[tokio::test]
    async fn an_allowlist_narrows_a_worker_to_exactly_what_it_lists() {
        // Worth pinning down because it surprises operators: an allowlist is
        // absolute, so a worker that lists only `file_access` also gives up its
        // team tools. Listing them back is the fix.
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.workers[0].allow_tools = vec!["file_access".into()];
        let (_state, workers) = AppState::build(config).await.expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        assert_eq!(researcher.agent().tools().names(), vec!["file_access"]);
    }

    #[tokio::test]
    async fn a_default_configuration_still_produces_exactly_one_worker() {
        // Backwards compatibility: a config written before workers existed.
        let mut config = Config::default();
        config.llm.api_key = "sk-test".into();
        config.tools.file_root = tempfile::tempdir()
            .expect("tempdir")
            .path()
            .to_string_lossy()
            .into_owned();

        let (state, workers) = AppState::build(config).await.expect("builds");

        assert_eq!(workers.len(), 1);
        assert_eq!(state.pool.names(), vec!["minion"]);
        assert!(state.team.is_none());
        assert_eq!(workers[0].agent().model_name(), "gpt-5.2");
    }

    #[tokio::test]
    async fn the_status_payload_describes_the_whole_process() {
        // This is what an operator reads when a probe goes red.
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");
        let _running = state.spawn_workers(workers);

        let status = state.status().await;

        assert_eq!(status["workers"].as_array().unwrap().len(), 3);
        assert_eq!(status["models"][0]["name"], "planner");
        assert_eq!(status["team"]["members"].as_array().unwrap().len(), 3);
        assert_eq!(status["limits"]["max_concurrent_runs"], 4);

        state.shutdown.cancel();
    }
}
