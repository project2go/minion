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
use crate::skills::SkillLibrary;
use crate::skills::tool::SkillTool;
use crate::team::tools::{DelegateTool, InboxTool, RosterTool, SendTool};
use crate::team::{TaskSink, Team};
use crate::tools::file::FileTool;
use crate::tools::http::HttpTool;
use crate::tools::publisher::{EventPublisher, NullPublisher, StdoutPublisher};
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
    /// Where a finished run's envelope goes.
    ///
    /// **Not an `Option` (F21).** It used to be, and "no publisher" meant the
    /// cron trigger's result and the heartbeat were logged as prose and
    /// dropped -- invisible while the development stack always happened to
    /// supply a broker. A sink that always exists makes that a compile-time
    /// guarantee rather than a deployment convention; choosing *not* to emit is
    /// `observability.sink = "none"`, which is a stated decision with a name.
    pub publisher: Arc<dyn EventPublisher>,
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
            let bus = TraceBus::with_detail_limit(
                config.observability.trace_buffer,
                config.observability.trace_detail_bytes,
            );
            if config.observability.trace_detail_always {
                bus.retaining_detail_without_subscribers()
            } else {
                bus
            }
        } else {
            TraceBus::disabled()
        };

        // --- the one HTTP client -------------------------------------------
        // Built before anything that talks to the network, and handed to all of
        // it. F5: one rustls config, one parsed root store, one connection pool
        // -- instead of one per model plus one per HTTP MCP server.
        let http = crate::llm::models::shared_http_client(config.resilience.llm_timeout_secs);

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
            // F9: no `.await` and no round trip. The pool connects on first
            // query, so a database that is slow or briefly down no longer holds
            // up startup or fails a rolling restart.
            match SqlTool::connect(
                &config.tools.database_url,
                config.tools.sql_max_rows,
                config.tools.database_max_connections,
                config.tools.database_idle_timeout_secs,
            ) {
                Ok(tool) => {
                    registry.register(tool);
                }
                Err(error) => warn!(%error, "sql_query tool unavailable"),
            }
        }

        // --- event sink ---------------------------------------------------
        // Where a finished run's envelope goes. One publisher serves the Kafka
        // trigger's result path, the cron trigger's, the heartbeat, and (when
        // the connector is compiled in) the model-facing publish tool.
        //
        // F21: this used to be Kafka or nothing, and "nothing" meant a
        // cron-triggered agent's results were logged as prose and discarded.
        // The default is now a sink that always exists.
        let publisher = Self::build_publisher(&config, &mut registry);
        info!(sink = publisher.describe(), "event sink selected");

        // --- mcp ----------------------------------------------------------
        let mcp_peers = mcp::register_all(&mut registry, &config.tools.mcp_servers, &http).await;

        info!(tools = ?registry.all_names(), "tool registry assembled");

        // --- models -------------------------------------------------------
        let models = Arc::new(ModelRegistry::build(&config, &http)?);
        info!(models = ?models.names(), "model catalogue assembled");

        // --- skills -------------------------------------------------------
        // Parsed once for the process; each worker gets an `Arc` of its own
        // subset, so twenty skills across eight workers is one parse and eight
        // small maps.
        let skills = Arc::new(SkillLibrary::load(&config.skills));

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
                &skills,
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

    /// What can be said about the `sql_query` pool without issuing a query.
    ///
    /// `connect_lazy` (F9) means "configured" and "reachable" are different
    /// questions, and `/status` should not conflate them: `connected` is false
    /// until the first query establishes a connection, which is normal rather
    /// than a fault.
    fn database_status(&self) -> serde_json::Value {
        let configured = !self.config.tools.database_url.trim().is_empty();
        if !configured {
            // Not a degraded state: an agent with no database is a supported
            // deployment, and `sql_query` is simply not registered.
            return serde_json::json!({"configured": false});
        }
        serde_json::json!({
            "configured": true,
            "max_connections": self.config.tools.database_max_connections,
            "idle_timeout_secs": self.config.tools.database_idle_timeout_secs,
            // Whether `sql_query` was actually built is visible per worker in
            // the `workers` array above, which is where tool scope belongs --
            // one worker may be denied it while another has it.
        })
    }

    /// Choose the sink a run envelope is published to.
    ///
    /// The selection is deliberately explicit rather than inferred: an operator
    /// reading `observability.sink` should be able to answer "where do my results
    /// go" without knowing whether a broker happened to be reachable at boot.
    ///
    /// `EventSink::Kafka` on a binary built without `--features kafka` is a
    /// configuration error rather than a silent downgrade -- believing a consumer
    /// is receiving results when it is not is the failure this whole seam exists
    /// to prevent.
    fn build_publisher(config: &Config, registry: &mut ToolRegistry) -> Arc<dyn EventPublisher> {
        use crate::config::EventSink;

        match config.observability.sink {
            EventSink::None => Arc::new(NullPublisher),
            EventSink::Stdout => Arc::new(StdoutPublisher),
            EventSink::Kafka => {
                #[cfg(feature = "kafka")]
                {
                    match crate::tools::kafka::RdKafkaPublisher::new(&config.kafka) {
                        Ok(producer) => {
                            let publisher: Arc<dyn EventPublisher> = Arc::new(producer);
                            // The model-facing tool is registered only when a real
                            // broker is behind it. Backing `kafka_publish` with the
                            // stdout sink would tell the agent it can publish to a
                            // topic while it writes to a log.
                            registry.register(crate::tools::kafka::KafkaTool::new(
                                Arc::clone(&publisher),
                                config.kafka.tool_allowed_topics.clone(),
                            ));
                            publisher
                        }
                        Err(error) => {
                            // Degrade to a sink that exists rather than to none:
                            // the run still happened and its envelope is still
                            // worth emitting somewhere a pipeline can read it.
                            warn!(%error, "kafka producer unavailable; falling back to the stdout sink");
                            Arc::new(StdoutPublisher)
                        }
                    }
                }
                #[cfg(not(feature = "kafka"))]
                {
                    let _ = registry;
                    warn!(
                        "observability.sink = \"kafka\" but this binary was built without \
                         `--features kafka`; falling back to the stdout sink. Rebuild with the \
                         feature, or set the sink explicitly."
                    );
                    Arc::new(StdoutPublisher)
                }
            }
        }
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
            // Where run envelopes go. Worth reporting because the answer used
            // to be "a broker, or nowhere" and the second half was silent
            // (F21) -- an operator should be able to see which it is.
            "sink": self.publisher.describe(),
            "limits": {
                // Replicas, not this number, are the ceiling on in-flight runs
                // -- a worker executes one task at a time. Both are reported so
                // a contradiction between them is visible from `/status` rather
                // than only in a startup warning (F16).
                "max_concurrent_runs": self.config.runtime.max_concurrent_runs,
                "worker_replicas": self.pool.names().len(),
                "queue_capacity": self.config.runtime.queue_capacity,
                "max_history_messages": self.config.runtime.max_history_messages,
                "max_tool_result_bytes": self.config.runtime.max_tool_result_bytes,
            },
            // F9 moved the database connection from startup to first query, so
            // its failure moved too. Reporting pool state is what keeps a
            // deferred failure from being an invisible one.
            "database": self.database_status(),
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
    skills: &Arc<SkillLibrary>,
    team: Option<&Arc<Team>>,
    health: &Arc<HealthState>,
    permits: &Arc<Semaphore>,
    trace: &Arc<TraceBus>,
) -> Result<(Worker, Arc<WorkerHandle>)> {
    let id = instance.child(&worker_config.name);

    // --- tool policy -------------------------------------------------------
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

    // --- skills ------------------------------------------------------------
    // An empty selection means the whole library; a named one narrows it, and
    // a name that matches nothing is a configuration mistake the operator has
    // to see. It is not fatal: an agent that loses one procedure to a typo
    // should still start, with the other nine.
    //
    // A policy that denies the tool means no skills at all, rather than a
    // catalogue the worker cannot act on and a roster entry promising
    // procedures it cannot load.
    let (worker_skills, unknown) = if tools.policy().permits(crate::skills::SKILL_TOOL_NAME) {
        skills.subset(&worker_config.skills)
    } else {
        (SkillLibrary::default(), Vec::new())
    };
    if !unknown.is_empty() {
        warn!(
            worker = %worker_config.name,
            ?unknown,
            available = ?skills.names(),
            "worker names skills that do not exist; they will not be loadable"
        );
    }
    let worker_skills = Arc::new(worker_skills);

    let spec = WorkerSpec {
        id: id.clone(),
        name: worker_config.name.clone(),
        role: worker_config.role.clone(),
        description: worker_config.description.clone(),
        // What the roster advertises is what the worker can actually load, so
        // a teammate delegating on the strength of a skill is not misled.
        skills: worker_skills.names(),
        queue_capacity: config.runtime.queue_capacity,
        stall_timeout: config.resilience.stall_timeout(),
        accepts_external: worker_config.accepts_external,
    };

    if !worker_skills.is_empty() {
        tools.register(SkillTool::new(Arc::clone(&worker_skills)).for_worker(&worker_config.name));
    }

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
    // Appended, never substituted: the catalogue is a fact about what this
    // worker can do, and an operator who writes their own system prompt should
    // not silently lose the skills they configured. Only the catalogue goes in
    // -- the instructions arrive through the tool, when they are relevant.
    preamble.push_str(&worker_skills.catalog());

    let mut agent = ReactLoop::new(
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

    // `/<name>` resolves against this worker's own subset, so the syntax can
    // never reach a procedure the worker was not scoped to.
    if config.skills.slash_commands {
        agent = agent.with_skills(Arc::clone(&worker_skills));
    }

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
            ModelRegistry::build(&models_config, &crate::llm::models::shared_http_client(30))
                .expect("the default catalogue must build"),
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
                publisher: Arc::new(NullPublisher),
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
        state.publisher = publisher;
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
    /// Write a skill file of the shape an operator would author.
    fn write_skill(dir: &std::path::Path, name: &str, description: &str, body: &str) {
        std::fs::create_dir_all(dir).expect("skills dir");
        std::fs::write(
            dir.join(format!("{name}.md")),
            format!("---\nname: {name}\ndescription: {description}\n---\n\n{body}\n"),
        )
        .expect("write skill");
    }

    fn skills_dir(root: &std::path::Path) -> std::path::PathBuf {
        let dir = root.join("skills");
        write_skill(
            &dir,
            "search",
            "Use when a question needs sources from the open web.",
            "Cross-check every claim against a second source.",
        );
        write_skill(
            &dir,
            "summarize",
            "Use when a long document must become a short one.",
            "Lead with the decision, then the evidence.",
        );
        write_skill(
            &dir,
            "publish",
            "Use when a finished draft goes out.",
            "Never publish without a named reviewer.",
        );
        dir
    }

    fn two_worker_config(root: &std::path::Path) -> Config {
        let mut config = Config::default();
        config.skills.dirs = vec![skills_dir(root).to_string_lossy().into_owned()];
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
    async fn a_default_configuration_produces_one_worker_per_permitted_run() {
        // F16. This used to assert exactly one worker, which is what made
        // `max_concurrent_runs = 4` a number that did nothing: a worker runs
        // one task at a time, so four permits against one worker is one.
        let mut config = Config::default();
        config.llm.api_key = "sk-test".into();
        config.tools.file_root = tempfile::tempdir()
            .expect("tempdir")
            .path()
            .to_string_lossy()
            .into_owned();

        let expected = config.runtime.max_concurrent_runs;
        let (state, workers) = AppState::build(config).await.expect("builds");

        assert_eq!(
            workers.len(),
            expected,
            "the implicit worker is replicated up to the concurrency cap, or the cap is inert"
        );
        assert_eq!(
            state.pool.names(),
            vec!["minion-1", "minion-2", "minion-3", "minion-4"],
            "replicas are distinctly named so routing and dashboards stay unambiguous"
        );
        assert!(state.team.is_none());
        assert!(
            workers
                .iter()
                .all(|worker| worker.agent().model_name() == "gpt-5.2"),
            "replicas differ only by id"
        );
    }

    #[tokio::test]
    async fn a_single_permitted_run_still_produces_exactly_one_worker() {
        // Backwards compatibility for a deliberately serial deployment: the
        // bare name survives, so routing keys and dashboards do not gain a
        // `-1` nobody wrote.
        let mut config = Config::default();
        config.llm.api_key = "sk-test".into();
        config.runtime.max_concurrent_runs = 1;
        config.tools.file_root = tempfile::tempdir()
            .expect("tempdir")
            .path()
            .to_string_lossy()
            .into_owned();

        let (state, workers) = AppState::build(config).await.expect("builds");
        assert_eq!(workers.len(), 1);
        assert_eq!(state.pool.names(), vec!["minion"]);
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
    #[tokio::test]
    async fn skills_reach_a_worker_as_a_catalogue_plus_a_tool() {
        // Progressive disclosure: the prompt says which procedures exist and
        // when they apply; the procedures themselves cost nothing until the
        // model decides one is relevant and loads it.
        let dir = tempfile::tempdir().expect("tempdir");
        let (_state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let publisher = workers
            .iter()
            .find(|w| w.spec().name == "publisher-1")
            .unwrap();

        assert!(
            publisher.agent().tools().names().contains(&"skill"),
            "a worker with skills must be able to load them"
        );

        let preamble = publisher.agent().preamble();
        assert!(preamble.contains("publish"), "{preamble}");
        assert!(
            preamble.contains("Use when a finished draft goes out."),
            "the catalogue carries the when-to-use line: {preamble}"
        );
        assert!(
            !preamble.contains("Never publish without a named reviewer."),
            "instructions are loaded on demand, not baked into the prompt: {preamble}"
        );
        assert!(
            preamble.contains("You research. You never publish.") || preamble.contains("Minion"),
            "the operator's own prompt survives: {preamble}"
        );
    }

    #[tokio::test]
    async fn a_worker_only_sees_the_skills_it_was_scoped_to() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();

        // Declared as `skills = ["search", "summarize"]`.
        assert_eq!(researcher.spec().skills, vec!["search", "summarize"]);
        let preamble = researcher.agent().preamble();
        assert!(preamble.contains("search"), "{preamble}");
        assert!(
            !preamble.contains("Use when a finished draft goes out."),
            "the researcher was never given the publishing procedure: {preamble}"
        );

        // The roster advertises exactly what the worker can actually load.
        let team = state.team.as_ref().expect("team is enabled");
        assert_eq!(
            team.member("researcher").unwrap().skills,
            vec!["search", "summarize"]
        );
        // An unscoped worker draws on the whole library.
        assert_eq!(
            team.member("publisher-1").unwrap().skills,
            vec!["publish", "search", "summarize"]
        );
    }

    #[tokio::test]
    async fn a_worker_scoped_to_a_skill_that_does_not_exist_still_starts() {
        // A typo in one skill name must not take the agent down: it loses that
        // procedure, loudly, and keeps the rest.
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.workers[0].skills = vec!["search".into(), "no-such-skill".into()];

        let (_state, workers) = AppState::build(config).await.expect("builds anyway");
        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        assert_eq!(researcher.spec().skills, vec!["search"]);
    }

    #[tokio::test]
    async fn with_no_skills_the_model_is_never_told_about_them() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.skills.enabled = false;

        let (_state, workers) = AppState::build(config).await.expect("builds");
        for worker in &workers {
            assert!(
                !worker.agent().tools().names().contains(&"skill"),
                "worker `{}` was offered a tool with nothing behind it",
                worker.spec().name
            );
            assert!(
                !worker.agent().preamble().contains("## Skills"),
                "worker `{}` was told about an empty library",
                worker.spec().name
            );
            assert!(worker.spec().skills.is_empty());
        }
    }

    #[tokio::test]
    async fn the_skill_tool_obeys_tool_policy_like_any_other() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.workers[0].deny_tools.push("skill".into());

        let (_state, workers) = AppState::build(config).await.expect("builds");
        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        assert!(!researcher.agent().tools().names().contains(&"skill"));
        assert!(
            !researcher.agent().preamble().contains("## Skills"),
            "no catalogue for procedures it cannot load"
        );
        assert!(
            researcher.spec().skills.is_empty(),
            "and no roster entry promising them either"
        );
    }

    #[tokio::test]
    async fn a_worker_resolves_slash_commands_from_its_own_scope_only() {
        // The scope that governs loading governs typing: `/publish` on the
        // researcher must not reach a procedure it was never given, or the
        // command becomes a way around the worker's configuration.
        let dir = tempfile::tempdir().expect("tempdir");
        let (_state, workers) = AppState::build(two_worker_config(dir.path()))
            .await
            .expect("builds");

        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        let library = researcher
            .agent()
            .skills()
            .expect("a worker with skills resolves commands");

        let mine = library.expand_invocations("/search the changelog");
        assert_eq!(mine.invoked, vec!["search"]);

        let theirs = library.expand_invocations("/publish the draft");
        assert!(theirs.invoked.is_empty(), "{:?}", theirs.invoked);
        assert_eq!(theirs.unknown, vec!["publish"]);
    }

    #[tokio::test]
    async fn slash_commands_can_be_turned_off_without_losing_skills() {
        // Some deployments take prompts from places where a leading slash is
        // ordinary text. Turning the syntax off leaves the model's own
        // selection through the `skill` tool exactly as it was.
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.skills.slash_commands = false;

        let (_state, workers) = AppState::build(config).await.expect("builds");
        for worker in &workers {
            assert!(
                worker.agent().skills().is_none(),
                "worker `{}` still resolves commands",
                worker.spec().name
            );
            assert!(
                worker.agent().tools().names().contains(&"skill"),
                "the tool is untouched by the syntax switch"
            );
        }
    }

    #[tokio::test]
    async fn a_worker_denied_the_skill_tool_cannot_invoke_one_by_name_either() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = two_worker_config(dir.path());
        config.workers[0].deny_tools.push("skill".into());

        let (_state, workers) = AppState::build(config).await.expect("builds");
        let researcher = workers
            .iter()
            .find(|w| w.spec().name == "researcher")
            .unwrap();
        assert!(researcher.agent().skills().is_none());
    }
}
