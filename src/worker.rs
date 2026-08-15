//! A single agent worker, and the pool that routes work to several of them.
//!
//! A worker owns one [`ReactLoop`], one bounded task queue, one control
//! channel, and one identity. Several run inside one process, which is what
//! makes a container hold a *team* rather than a single agent: a researcher
//! scoped to a read-only sandbox and a publisher that may write are genuinely
//! different agents even though they share a binary, a set of HTTP clients, and
//! a set of MCP child processes.
//!
//! ## Listening while working
//!
//! The property that makes a worker operable is that its command channel is
//! serviced *during* a run, not between runs. The main loop selects over the
//! run future and the command receiver at the same time, so a pause, a stop, or
//! an urgent preemption lands while the agent is mid-task instead of being
//! queued behind twelve turns of work. Commands take effect at the run's next
//! turn boundary, which is the last point at which the agent's state is
//! consistent (see [`crate::control`]).
//!
//! ## Getting unwedged
//!
//! Timeouts inside the loop cover a tool that returns late. They cannot cover a
//! tool that blocks its thread or ignores cancellation, so the worker keeps its
//! own watchdog: if a run stops reaching checkpoints for longer than the stall
//! timeout, the worker *drops* the run future. Dropping cancels it outright,
//! which is the only recovery that works when the run is stuck somewhere no
//! deadline reaches.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde::Serialize;
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::control::{RunControl, RunState};
use crate::error::{MinionError, Result};
use crate::id::InstanceId;
use crate::llm::ReactLoop;
use crate::llm::r#loop::RunOutcome;
use crate::monitor::HealthState;
use crate::team::{DelegatedTask, Member, MessageKind, Recipient, TaskSink, Team, TeamMessage};

/// Where a task came from, which decides where its result goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Origin {
    /// A trigger: CLI, REST, Kafka, cron.
    External,
    /// A teammate, via `team_delegate`.
    Team { from: String, ticket: String },
}

/// One unit of work for a worker.
#[derive(Debug)]
pub struct Assignment {
    pub prompt: String,
    pub correlation_id: Option<String>,
    pub origin: Origin,
    /// Where to send the outcome, for callers that wait for it.
    pub reply: Option<oneshot::Sender<RunOutcome>>,
}

impl Assignment {
    pub fn new(prompt: impl Into<String>, correlation_id: Option<String>) -> Self {
        Self {
            prompt: prompt.into(),
            correlation_id,
            origin: Origin::External,
            reply: None,
        }
    }

    fn with_reply(mut self) -> (Self, oneshot::Receiver<RunOutcome>) {
        let (tx, rx) = oneshot::channel();
        self.reply = Some(tx);
        (self, rx)
    }
}

/// An operator instruction to a worker.
#[derive(Debug)]
pub enum ControlCommand {
    /// Hold at the next turn boundary; also stops picking up new tasks.
    Pause,
    /// Release a paused worker.
    Resume,
    /// Abandon the current task. The worker stays available for the next one.
    Stop { reason: String },
    /// Abandon the current task and run this one instead.
    Preempt(Box<Assignment>),
    /// Report status.
    Status(oneshot::Sender<WorkerStatus>),
}

/// What a worker is doing right now.
#[derive(Debug, Clone, Serialize)]
pub struct WorkerStatus {
    pub id: String,
    pub name: String,
    pub role: String,
    /// `idle`, `running`, `paused`, or `stopping`.
    pub state: &'static str,
    pub model: String,
    pub skills: Vec<String>,
    pub tools: Vec<String>,
    /// Correlation id of the task in flight, when there is one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_task: Option<String>,
    pub queued: usize,
    pub runs_completed: u64,
    pub runs_failed: u64,
    pub runs_cancelled: u64,
    pub accepts_external: bool,
}

/// Counters shared between a worker and its handle.
#[derive(Debug, Default)]
struct Counters {
    completed: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    busy: AtomicBool,
}

/// Identity and sizing for a worker. Everything here is knowable without
/// building a model client, which is what lets tests drive a real worker.
#[derive(Debug, Clone)]
pub struct WorkerSpec {
    pub id: InstanceId,
    pub name: String,
    pub role: String,
    pub description: String,
    pub skills: Vec<String>,
    pub queue_capacity: usize,
    /// How long a run may make no progress before it is abandoned.
    pub stall_timeout: Option<Duration>,
    /// Whether externally triggered work may be routed here.
    pub accepts_external: bool,
}

impl WorkerSpec {
    pub fn new(id: InstanceId, name: impl Into<String>) -> Self {
        Self {
            id,
            name: name.into(),
            role: "worker".into(),
            description: String::new(),
            skills: Vec::new(),
            queue_capacity: 64,
            stall_timeout: Some(Duration::from_secs(600)),
            accepts_external: true,
        }
    }

    pub fn member(&self) -> Member {
        Member {
            id: self.id.clone(),
            name: self.name.clone(),
            role: self.role.clone(),
            description: self.description.clone(),
            skills: self.skills.clone(),
        }
    }
}

/// The caller's side of a worker: submit work, steer it, read its status.
#[derive(Debug)]
pub struct WorkerHandle {
    spec: WorkerSpec,
    tasks: mpsc::Sender<Assignment>,
    commands: mpsc::Sender<ControlCommand>,
    counters: Arc<Counters>,
}

impl WorkerHandle {
    pub fn id(&self) -> &InstanceId {
        &self.spec.id
    }

    pub fn name(&self) -> &str {
        &self.spec.name
    }

    pub fn role(&self) -> &str {
        &self.spec.role
    }

    pub fn accepts_external(&self) -> bool {
        self.spec.accepts_external
    }

    /// Queue depth plus whatever is in flight -- the number the router compares
    /// when picking the least-loaded worker.
    pub fn load(&self) -> usize {
        let queued = self.tasks.max_capacity() - self.tasks.capacity();
        queued + usize::from(self.counters.busy.load(Ordering::Relaxed))
    }

    pub fn is_busy(&self) -> bool {
        self.counters.busy.load(Ordering::Relaxed)
    }

    /// Queue a task without waiting for its result.
    ///
    /// A full queue is refused rather than awaited: blocking here would push
    /// backpressure into a Kafka consumer or an HTTP handler, where it turns
    /// into consumer-group rebalances and socket timeouts instead of a clean
    /// "busy" the caller can retry.
    pub fn submit(&self, assignment: Assignment) -> Result<()> {
        self.tasks
            .try_send(assignment)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => MinionError::ToolFailed {
                    tool: "worker".into(),
                    source_message: format!(
                        "worker `{}` queue is full ({} deep); retry shortly",
                        self.spec.name,
                        self.tasks.max_capacity()
                    ),
                },
                mpsc::error::TrySendError::Closed(_) => {
                    MinionError::Cancelled(format!("worker `{}` has shut down", self.spec.name))
                }
            })
    }

    /// Queue a task and wait for its outcome.
    pub async fn execute(
        &self,
        prompt: impl Into<String>,
        correlation_id: Option<String>,
    ) -> Result<RunOutcome> {
        let (assignment, reply) = Assignment::new(prompt, correlation_id).with_reply();
        self.submit(assignment)?;
        reply
            .await
            .map_err(|_| MinionError::Cancelled("worker dropped the task".into()))
    }

    async fn command(&self, command: ControlCommand) -> Result<()> {
        self.commands.send(command).await.map_err(|_| {
            MinionError::Cancelled(format!("worker `{}` has shut down", self.spec.name))
        })
    }

    pub async fn pause(&self) -> Result<()> {
        self.command(ControlCommand::Pause).await
    }

    pub async fn resume(&self) -> Result<()> {
        self.command(ControlCommand::Resume).await
    }

    pub async fn stop(&self, reason: impl Into<String>) -> Result<()> {
        self.command(ControlCommand::Stop {
            reason: reason.into(),
        })
        .await
    }

    /// Abandon whatever is running and take this task instead.
    pub async fn preempt(&self, assignment: Assignment) -> Result<()> {
        self.command(ControlCommand::Preempt(Box::new(assignment)))
            .await
    }

    pub async fn status(&self) -> Result<WorkerStatus> {
        let (tx, rx) = oneshot::channel();
        self.command(ControlCommand::Status(tx)).await?;
        rx.await
            .map_err(|_| MinionError::Cancelled("worker dropped the status request".into()))
    }
}

/// Delegated tasks enter through the same queue as everything else, so a
/// teammate cannot jump the line or bypass the worker's bounds.
#[async_trait]
impl TaskSink for WorkerHandle {
    async fn submit(&self, task: DelegatedTask) -> Result<()> {
        WorkerHandle::submit(
            self,
            Assignment {
                prompt: task.prompt,
                correlation_id: Some(task.ticket.clone()),
                origin: Origin::Team {
                    from: task.from,
                    ticket: task.ticket,
                },
                reply: None,
            },
        )
    }
}

/// Everything a worker is, except its two receivers.
///
/// Split out so that the main loop can hold `&mut` to the receivers and `&mut`
/// to the worker's state at the same time -- which is precisely what lets a
/// command be handled while a run future is alive.
struct WorkerCore {
    spec: WorkerSpec,
    agent: ReactLoop,
    control: Arc<RunControl>,
    counters: Arc<Counters>,
    team: Option<Arc<Team>>,
    health: Arc<HealthState>,
    /// Process-wide cap on simultaneous runs; bounds peak memory across all
    /// workers rather than per worker.
    concurrency: Option<Arc<Semaphore>>,
    current_task: Option<String>,
}

/// The running half of a worker.
pub struct Worker {
    core: WorkerCore,
    tasks: mpsc::Receiver<Assignment>,
    commands: mpsc::Receiver<ControlCommand>,
}

impl Worker {
    /// Build a worker and its handle.
    pub fn new(
        spec: WorkerSpec,
        agent: ReactLoop,
        health: Arc<HealthState>,
    ) -> (Self, Arc<WorkerHandle>) {
        let (task_tx, task_rx) = mpsc::channel(spec.queue_capacity.max(1));
        // Commands get their own channel so an operator can always reach a
        // worker whose task queue is full -- "pause the thing that is
        // overloaded" must not be blocked by the overload.
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        let counters = Arc::new(Counters::default());

        let handle = Arc::new(WorkerHandle {
            spec: spec.clone(),
            tasks: task_tx,
            commands: cmd_tx,
            counters: Arc::clone(&counters),
        });

        let worker = Self {
            core: WorkerCore {
                spec,
                agent,
                control: Arc::new(RunControl::new()),
                counters,
                team: None,
                health,
                concurrency: None,
                current_task: None,
            },
            tasks: task_rx,
            commands: cmd_rx,
        };

        (worker, handle)
    }

    pub fn with_team(mut self, team: Arc<Team>) -> Self {
        self.core.team = Some(team);
        self
    }

    pub fn with_concurrency(mut self, permits: Arc<Semaphore>) -> Self {
        self.core.concurrency = Some(permits);
        self
    }

    pub fn spec(&self) -> &WorkerSpec {
        &self.core.spec
    }

    /// The agent this worker will run. Exposed for tests that need to assert
    /// what a worker was actually wired with -- its toolbelt, its scope, its
    /// prompt -- without starting it or reaching a provider.
    #[cfg(test)]
    pub fn agent(&self) -> &ReactLoop {
        &self.core.agent
    }

    /// The worker's lifetime: take work, run it, stay steerable throughout.
    pub async fn run(self, shutdown: CancellationToken) {
        let Self {
            mut core,
            mut tasks,
            mut commands,
        } = self;

        info!(
            worker = %core.spec.name,
            id = %core.spec.id,
            role = %core.spec.role,
            "worker started"
        );

        // Set aside by a preemption, to run as soon as the current task ends.
        let mut pending: Option<Assignment> = None;

        loop {
            let next = match pending.take() {
                Some(assignment) => Some(assignment),
                None => {
                    tokio::select! {
                        // Shutdown wins over new work: a draining worker must
                        // not start a task it cannot finish.
                        biased;

                        _ = shutdown.cancelled() => None,

                        Some(command) = commands.recv() => {
                            let queued = tasks.len();
                            match core.apply(command, queued) {
                                Some(assignment) => Some(assignment),
                                None => continue,
                            }
                        }

                        assignment = tasks.recv() => assignment,
                    }
                }
            };

            let Some(assignment) = next else {
                break;
            };

            if let Some(preempted) = core
                .execute(assignment, &mut commands, &tasks, &shutdown)
                .await
            {
                pending = Some(preempted);
            }
        }

        // Leave the roster before the process tears down, so teammates stop
        // addressing a worker that can no longer answer.
        if let Some(team) = &core.team {
            team.unregister(&core.spec.name);
        }
        info!(worker = %core.spec.name, "worker stopped");
    }
}

impl WorkerCore {
    fn state(&self) -> &'static str {
        match (
            self.counters.busy.load(Ordering::Relaxed),
            self.control.state(),
        ) {
            (_, RunState::Paused) => "paused",
            (_, RunState::Stopping) => "stopping",
            (true, _) => "running",
            (false, _) => "idle",
        }
    }

    fn status(&self, queued: usize) -> WorkerStatus {
        WorkerStatus {
            id: self.spec.id.as_str().to_string(),
            name: self.spec.name.clone(),
            role: self.spec.role.clone(),
            state: self.state(),
            model: self.agent.model_name().to_string(),
            skills: self.spec.skills.clone(),
            tools: self
                .agent
                .tools()
                .names()
                .into_iter()
                .map(str::to_string)
                .collect(),
            current_task: self.current_task.clone(),
            queued,
            runs_completed: self.counters.completed.load(Ordering::Relaxed),
            runs_failed: self.counters.failed.load(Ordering::Relaxed),
            runs_cancelled: self.counters.cancelled.load(Ordering::Relaxed),
            accepts_external: self.spec.accepts_external,
        }
    }

    /// Apply a command. Returns an assignment when the command preempts.
    fn apply(&mut self, command: ControlCommand, queued: usize) -> Option<Assignment> {
        match command {
            ControlCommand::Pause => {
                info!(worker = %self.spec.name, "paused");
                self.control.pause();
                None
            }
            ControlCommand::Resume => {
                info!(worker = %self.spec.name, "resumed");
                self.control.resume();
                None
            }
            ControlCommand::Stop { reason } => {
                info!(worker = %self.spec.name, %reason, "stopping current task");
                self.control.stop(reason);
                None
            }
            ControlCommand::Preempt(assignment) => {
                info!(worker = %self.spec.name, "preempted by an urgent task");
                self.control.stop("preempted by a more urgent task");
                Some(*assignment)
            }
            ControlCommand::Status(reply) => {
                let _ = reply.send(self.status(queued));
                None
            }
        }
    }

    /// Run one task while remaining responsive to commands.
    ///
    /// Returns an assignment if the run was preempted by one.
    async fn execute(
        &mut self,
        assignment: Assignment,
        commands: &mut mpsc::Receiver<ControlCommand>,
        tasks: &mpsc::Receiver<Assignment>,
        shutdown: &CancellationToken,
    ) -> Option<Assignment> {
        // A permit is held for the whole run, so `max_concurrent_runs` bounds
        // how many conversation histories exist at once across every worker.
        let _permit = match &self.concurrency {
            Some(semaphore) => match Arc::clone(semaphore).acquire_owned().await {
                Ok(permit) => Some(permit),
                Err(_) => return None,
            },
            None => None,
        };

        let Assignment {
            prompt,
            correlation_id,
            origin,
            reply,
        } = assignment;

        self.control.begin_task();
        self.counters.busy.store(true, Ordering::Relaxed);
        self.current_task = correlation_id.clone();

        let mut preempted = None;
        let mut abandoned = false;

        // Cloned so the run future borrows a local rather than `self`, which
        // is what lets commands mutate worker state while it is in flight.
        // Every field of a `ReactLoop` is an `Arc`, so this is a refcount bump.
        let agent = self.agent.clone();
        // Boxed rather than pinned in place so that abandoning a wedged run can
        // actually free it below: dropping a `Pin<&mut _>` from `tokio::pin!`
        // drops only the borrow, leaving the future -- and its buffers -- alive
        // on this stack frame until the whole task finishes.
        let mut run = Box::pin(agent.run_controlled(prompt, Arc::clone(&self.control)));

        // Checked often relative to the stall timeout so detection is prompt
        // without the tick itself becoming a cost.
        let mut watchdog = self.spec.stall_timeout.map(|limit| {
            let mut ticker = tokio::time::interval(watchdog_period(limit));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            (ticker, limit)
        });

        let result = loop {
            tokio::select! {
                biased;

                // Commands are serviced *during* the run: this is what makes a
                // worker steerable rather than merely observable.
                Some(command) = commands.recv() => {
                    let queued = tasks.len();
                    if let Some(assignment) = self.apply(command, queued) {
                        preempted = Some(assignment);
                    }
                }

                _ = shutdown.cancelled(), if !self.control.is_stopping() => {
                    // Ask nicely; the run ends at its next boundary and the
                    // caller still receives an outcome.
                    self.control.stop("process is shutting down");
                }

                _ = async {
                    match watchdog.as_mut() {
                        Some((ticker, _)) => { ticker.tick().await; }
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some((_, limit)) = &watchdog
                        && self.control.is_stalled(*limit)
                    {
                        // Dropping the future is the only recovery that works
                        // when a run is stuck somewhere no deadline reaches.
                        error!(
                            worker = %self.spec.name,
                            idle_secs = self.control.idle_for().as_secs(),
                            "run made no progress; abandoning it to unwedge the worker"
                        );
                        abandoned = true;
                        break Err(MinionError::Timeout {
                            operation: format!("stalled run on worker `{}`", self.spec.name),
                            seconds: limit.as_secs(),
                        });
                    }
                }

                outcome = &mut run => break outcome,
            }
        };

        if abandoned {
            // Release the wedged run's memory now rather than holding it for
            // the rest of this task's bookkeeping.
            drop(run);
        }

        let cancelled = matches!(result, Err(MinionError::Cancelled(_)));
        let outcome = RunOutcome::from_result(result, correlation_id)
            .from_agent(self.spec.id.as_str(), &self.spec.name);

        if cancelled {
            self.counters.cancelled.fetch_add(1, Ordering::Relaxed);
        } else if outcome.ok {
            self.counters.completed.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counters.failed.fetch_add(1, Ordering::Relaxed);
        }
        self.health.record_run(outcome.ok);
        self.counters.busy.store(false, Ordering::Relaxed);
        self.current_task = None;
        // The stop applied to that task, not to the worker: clear it now so the
        // worker reports itself idle and picks up the next task. A pause is
        // deliberately left in place -- it is a statement about the worker.
        self.control.begin_task();

        debug!(
            worker = %self.spec.name,
            ok = outcome.ok,
            turns = outcome.turns,
            "task finished"
        );

        self.deliver(&origin, &outcome);

        if let Some(reply) = reply {
            // A dropped receiver just means the caller gave up waiting.
            let _ = reply.send(outcome);
        }

        preempted
    }

    /// Send a delegated task's result back to whoever asked for it.
    fn deliver(&self, origin: &Origin, outcome: &RunOutcome) {
        let (Origin::Team { from, ticket }, Some(team)) = (origin, &self.team) else {
            return;
        };

        let body = if outcome.ok {
            outcome.output.clone()
        } else {
            format!(
                "the task failed: {}",
                outcome.error.as_deref().unwrap_or("unknown error")
            )
        };

        let message = TeamMessage::new(
            &self.spec.member(),
            Recipient::Member(from.clone()),
            MessageKind::TaskResult,
            format!("result for {ticket}"),
            body,
        );
        if let Err(error) = team.send(message) {
            // The requester may have shut down; that is not this worker's
            // problem, but it must be visible.
            warn!(%error, worker = %self.spec.name, "could not deliver task result");
        }
    }
}

/// Check four times per stall window, within sane bounds.
fn watchdog_period(limit: Duration) -> Duration {
    (limit / 4).clamp(Duration::from_secs(1), Duration::from_secs(60))
}

/// Routes work to workers.
#[derive(Default)]
pub struct WorkerPool {
    handles: Vec<Arc<WorkerHandle>>,
}

impl WorkerPool {
    pub fn new(handles: Vec<Arc<WorkerHandle>>) -> Self {
        Self { handles }
    }

    pub fn handles(&self) -> &[Arc<WorkerHandle>] {
        &self.handles
    }

    pub fn len(&self) -> usize {
        self.handles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    pub fn get(&self, name: &str) -> Option<&Arc<WorkerHandle>> {
        self.handles.iter().find(|h| h.name() == name)
    }

    /// Pick a worker for a task.
    ///
    /// `target` is a worker name, `role:<role>`, or nothing at all. With no
    /// target, work goes to the least loaded worker that accepts external
    /// tasks -- which is what keeps one slow run from queueing behind itself
    /// while a sibling sits idle.
    pub fn route(&self, target: Option<&str>) -> Result<&Arc<WorkerHandle>> {
        let candidates: Vec<&Arc<WorkerHandle>> =
            match target.map(str::trim).filter(|t| !t.is_empty()) {
                Some(target) => match target.strip_prefix("role:") {
                    Some(role) => self
                        .handles
                        .iter()
                        .filter(|h| h.role().eq_ignore_ascii_case(role.trim()))
                        .collect(),
                    None => self.handles.iter().filter(|h| h.name() == target).collect(),
                },
                None => self
                    .handles
                    .iter()
                    .filter(|h| h.accepts_external())
                    .collect(),
            };

        candidates
            .into_iter()
            .min_by_key(|h| h.load())
            .ok_or_else(|| match target {
                Some(target) => MinionError::Config(format!(
                    "no worker matches `{target}`; known workers: {}",
                    self.names().join(", ")
                )),
                None => MinionError::Config("no worker accepts externally triggered tasks".into()),
            })
    }

    /// Run a task on the routed worker and wait for the outcome.
    pub async fn execute(
        &self,
        target: Option<&str>,
        prompt: impl Into<String>,
        correlation_id: Option<String>,
    ) -> Result<RunOutcome> {
        self.route(target)?.execute(prompt, correlation_id).await
    }

    pub fn names(&self) -> Vec<&str> {
        self.handles.iter().map(|h| h.name()).collect()
    }

    /// Status of every worker, for the health and describe endpoints.
    pub async fn statuses(&self) -> Vec<WorkerStatus> {
        let mut out = Vec::with_capacity(self.handles.len());
        for handle in &self.handles {
            match handle.status().await {
                Ok(status) => out.push(status),
                // A worker that cannot answer is still worth reporting -- an
                // absent row would read as "no such worker".
                Err(error) => warn!(worker = handle.name(), %error, "status unavailable"),
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TeamConfig;
    use crate::llm::engine::testing::ScriptedBrain;
    use crate::tools::registry::ToolRegistry;
    use rig_core::completion::AssistantContent;

    fn spec(name: &str) -> WorkerSpec {
        let mut spec = WorkerSpec::new(InstanceId::generate(name), name);
        spec.stall_timeout = None;
        spec
    }

    fn agent_for(brain: Arc<dyn crate::llm::engine::Brain>, registry: ToolRegistry) -> ReactLoop {
        ReactLoop::new(brain, Arc::new(registry), 12)
    }

    fn scripted(text: &str) -> Arc<dyn crate::llm::engine::Brain> {
        Arc::new(ScriptedBrain::always_text("m", text))
    }

    /// Start a worker on the current runtime, returning its handle.
    fn start(worker: Worker) -> (CancellationToken, tokio::task::JoinHandle<()>) {
        let token = CancellationToken::new();
        let handle = tokio::spawn(worker.run(token.clone()));
        (token, handle)
    }

    fn team() -> Arc<Team> {
        Team::new(&TeamConfig {
            enabled: true,
            ..Default::default()
        })
    }

    // -----------------------------------------------------------------
    // Executing work
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn a_worker_runs_a_submitted_task_and_returns_its_outcome() {
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("solo"),
            agent_for(scripted("all done"), ToolRegistry::new()),
            Arc::clone(&health),
        );
        let (token, joined) = start(worker);

        let outcome = handle
            .execute("do the thing", Some("corr-1".into()))
            .await
            .expect("runs");

        assert!(outcome.ok);
        assert_eq!(outcome.output, "all done");
        assert_eq!(outcome.correlation_id.as_deref(), Some("corr-1"));
        assert_eq!(health.snapshot_runs(), (1, 0));

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn outcomes_name_the_worker_that_produced_them() {
        // Several workers per container and several containers per topic: an
        // unattributable result cannot be debugged.
        let health = HealthState::new("test");
        let spec = spec("researcher");
        let expected_id = spec.id.as_str().to_string();
        let (worker, handle) =
            Worker::new(spec, agent_for(scripted("ok"), ToolRegistry::new()), health);
        let (token, joined) = start(worker);

        let outcome = handle.execute("go", None).await.expect("runs");

        assert_eq!(outcome.worker.as_deref(), Some("researcher"));
        assert_eq!(outcome.agent_id.as_deref(), Some(expected_id.as_str()));

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn tasks_queue_up_and_run_in_order() {
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("serial"),
            agent_for(scripted("done"), ToolRegistry::new()),
            health,
        );
        let (token, joined) = start(worker);

        let first = handle.execute("a", Some("1".into()));
        let second = handle.execute("b", Some("2".into()));
        let (a, b) = tokio::join!(first, second);

        assert_eq!(a.unwrap().correlation_id.as_deref(), Some("1"));
        assert_eq!(b.unwrap().correlation_id.as_deref(), Some("2"));

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn a_full_queue_is_refused_rather_than_awaited() {
        // Blocking here would push backpressure into a Kafka consumer, where it
        // becomes a rebalance instead of a retryable "busy".
        let health = HealthState::new("test");
        let mut spec = spec("tiny");
        spec.queue_capacity = 1;
        let (worker, handle) = Worker::new(
            spec,
            agent_for(scripted("done"), ToolRegistry::new()),
            health,
        );
        // Deliberately not started: nothing drains the queue.
        drop(worker.spec().clone());

        handle.submit(Assignment::new("first", None)).expect("fits");
        let err = handle
            .submit(Assignment::new("second", None))
            .expect_err("queue is full");

        assert!(err.to_string().contains("queue is full"), "{err}");
        assert!(
            err.to_string().contains("retry"),
            "must be actionable: {err}"
        );
    }

    // -----------------------------------------------------------------
    // Steering a run in flight
    // -----------------------------------------------------------------

    /// A gate that, once opened, stays open.
    ///
    /// Stickiness matters: a run that is preempted is followed by another run
    /// on the same agent, and a one-shot notification would leave the second
    /// one blocked on a gate nobody is going to open again.
    #[derive(Default)]
    struct Gate {
        open: AtomicBool,
        signal: tokio::sync::Notify,
    }

    impl Gate {
        fn open(&self) {
            self.open.store(true, Ordering::SeqCst);
            self.signal.notify_waiters();
        }

        async fn wait(&self) {
            while !self.open.load(Ordering::SeqCst) {
                self.signal.notified().await;
            }
        }
    }

    /// A tool that blocks until the gate opens, so a run can be held mid-flight
    /// while the test issues commands.
    struct GateTool(Arc<Gate>);

    #[async_trait]
    impl crate::tools::registry::DynTool for GateTool {
        fn name(&self) -> &str {
            "gate"
        }
        fn definition(&self) -> rig_core::completion::ToolDefinition {
            rig_core::completion::ToolDefinition {
                name: "gate".into(),
                description: "waits".into(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
            }
        }
        async fn invoke(&self, _: serde_json::Value) -> Result<String> {
            self.0.wait().await;
            Ok("released".into())
        }
    }

    fn gated_agent(gate: Arc<Gate>, turns: usize) -> ReactLoop {
        let mut registry = ToolRegistry::new();
        registry.register_dyn(Arc::new(GateTool(gate)));
        let brain = Arc::new(ScriptedBrain::new(
            "m",
            (0..turns)
                .map(|i| {
                    Ok(vec![AssistantContent::tool_call(
                        format!("c{i}"),
                        "gate",
                        serde_json::json!({}),
                    )])
                })
                .collect(),
        ));
        agent_for(brain, registry)
    }

    #[tokio::test]
    async fn a_worker_answers_commands_while_a_task_is_running() {
        // The property that makes a worker operable: the command channel is
        // serviced during a run, not between runs.
        let gate = Arc::new(Gate::default());
        let health = HealthState::new("test");
        let (worker, handle) =
            Worker::new(spec("busy"), gated_agent(Arc::clone(&gate), 20), health);
        let (token, joined) = start(worker);

        handle
            .submit(Assignment::new("long task", Some("t-1".into())))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;

        // The run is parked inside a tool, and status still answers.
        let status = handle.status().await.expect("status while busy");
        assert_eq!(status.state, "running");
        assert_eq!(status.current_task.as_deref(), Some("t-1"));
        assert!(handle.is_busy());

        handle.stop("that's enough").await.unwrap();
        gate.open();

        tokio::time::sleep(Duration::from_millis(50)).await;
        let status = handle.status().await.expect("status after stop");
        assert_eq!(status.runs_cancelled, 1, "the stop must have landed");

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn stopping_a_run_returns_a_cancelled_outcome_to_the_caller() {
        // A caller waiting on a stopped run must be answered, not left hanging.
        let gate = Arc::new(Gate::default());
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("stoppable"),
            gated_agent(Arc::clone(&gate), 20),
            health,
        );
        let (token, joined) = start(worker);

        let waiting = tokio::spawn({
            let handle = Arc::clone(&handle);
            async move { handle.execute("long task", Some("t-1".into())).await }
        });

        tokio::time::sleep(Duration::from_millis(30)).await;
        handle.stop("operator cancelled").await.unwrap();
        gate.open();

        let outcome = waiting.await.unwrap().expect("answered");
        assert!(!outcome.ok);
        assert!(outcome.error.unwrap().contains("operator cancelled"));

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn a_stopped_worker_accepts_the_next_task() {
        // Stop applies to the task, not to the worker: an operator who kills a
        // bad task should not have to restart the container.
        let gate = Arc::new(Gate::default());
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("resilient"),
            gated_agent(Arc::clone(&gate), 20),
            health,
        );
        let (token, joined) = start(worker);

        handle.submit(Assignment::new("doomed", None)).unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        handle.stop("wrong task").await.unwrap();
        gate.open();
        tokio::time::sleep(Duration::from_millis(50)).await;

        let status = handle.status().await.expect("status");
        assert_eq!(status.state, "idle", "the worker itself is fine");
        assert_eq!(status.runs_cancelled, 1);

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn pausing_holds_new_work_until_resumed() {
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("pausable"),
            agent_for(scripted("done"), ToolRegistry::new()),
            health,
        );
        let (token, joined) = start(worker);

        handle.pause().await.unwrap();
        let waiting = tokio::spawn({
            let handle = Arc::clone(&handle);
            async move { handle.execute("held", None).await }
        });

        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !waiting.is_finished(),
            "a paused worker must not run the task"
        );
        assert_eq!(handle.status().await.unwrap().state, "paused");

        handle.resume().await.unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("resumes promptly")
            .unwrap()
            .expect("runs");
        assert!(outcome.ok);

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn an_urgent_task_preempts_the_running_one() {
        let gate = Arc::new(Gate::default());
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("preemptible"),
            gated_agent(Arc::clone(&gate), 20),
            health,
        );
        let (token, joined) = start(worker);

        handle
            .submit(Assignment::new("slow work", Some("slow".into())))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;

        let (urgent, reply) = Assignment::new("incident", Some("urgent".into())).with_reply();
        handle.preempt(urgent).await.unwrap();
        gate.open();

        // The urgent task runs next -- ahead of anything queued behind it.
        let outcome = tokio::time::timeout(Duration::from_secs(2), reply)
            .await
            .expect("urgent task runs promptly")
            .expect("answered");
        assert_eq!(outcome.correlation_id.as_deref(), Some("urgent"));

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wedged_run_is_abandoned_by_the_watchdog() {
        // The scenario the watchdog exists for: a tool whose own deadline is
        // far longer than the stall window -- or which ignores cancellation
        // entirely -- parks the run somewhere no in-loop timeout will reach.
        // Dropping the run future is then the only recovery.
        let health = HealthState::new("test");
        let mut spec = spec("wedged");
        spec.stall_timeout = Some(Duration::from_secs(60));

        let gate = Arc::new(Gate::default());
        let agent = gated_agent(Arc::clone(&gate), 20)
            .with_tool_timeout(Duration::from_secs(3_600))
            .with_run_timeout(None);
        let (worker, handle) = Worker::new(spec, agent, Arc::clone(&health));
        let (token, joined) = start(worker);

        let waiting = tokio::spawn({
            let handle = Arc::clone(&handle);
            async move { handle.execute("wedge me", None).await }
        });

        // Nothing will ever open the gate.
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(120)).await;

        let outcome = waiting
            .await
            .expect("the watchdog must free the caller")
            .expect("answered");

        assert!(!outcome.ok);
        assert!(
            outcome.error.as_deref().unwrap().contains("stalled"),
            "got {:?}",
            outcome.error
        );

        // And crucially the worker is usable again.
        assert_eq!(handle.status().await.unwrap().state, "idle");

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_ends_the_current_run_and_still_answers_the_caller() {
        let gate = Arc::new(Gate::default());
        let health = HealthState::new("test");
        let (worker, handle) =
            Worker::new(spec("draining"), gated_agent(Arc::clone(&gate), 20), health);
        let (token, joined) = start(worker);

        let waiting = tokio::spawn({
            let handle = Arc::clone(&handle);
            async move { handle.execute("long", None).await }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;

        token.cancel();
        gate.open();

        let outcome = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("shutdown must not strand the caller")
            .unwrap()
            .expect("answered");
        assert!(!outcome.ok);
        assert!(outcome.error.unwrap().contains("shutting down"));

        joined.await.unwrap();
    }

    // -----------------------------------------------------------------
    // Team integration
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn a_delegated_task_runs_and_its_result_is_mailed_back() {
        // The delegation contract end to end: submit, run, reply as mail.
        let team = team();
        let health = HealthState::new("test");
        let mut spec = spec("bob");
        spec.role = "researcher".into();

        let (worker, handle) = Worker::new(
            spec.clone(),
            agent_for(scripted("found three sources"), ToolRegistry::new()),
            health,
        );
        let worker = worker.with_team(Arc::clone(&team));
        team.register(
            spec.member(),
            Some(Arc::clone(&handle) as Arc<dyn TaskSink>),
        );

        let boss = Member {
            id: InstanceId::generate("boss"),
            name: "boss".into(),
            role: "leader".into(),
            description: String::new(),
            skills: vec![],
        };
        team.register(boss.clone(), None);

        let (token, joined) = start(worker);

        let ticket = team
            .delegate(&boss, "bob", "find sources")
            .await
            .expect("delegates");

        // The result arrives as mail rather than as a blocking return.
        let mut mail = Vec::new();
        for _ in 0..50 {
            mail = team.drain_inbox("boss", 5);
            if !mail.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(mail.len(), 1, "the leader should have been told");
        assert_eq!(mail[0].kind, MessageKind::TaskResult);
        assert_eq!(mail[0].from, "bob");
        assert!(mail[0].subject.contains(&ticket));
        assert_eq!(mail[0].body, "found three sources");

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn a_failed_delegated_task_still_reports_back() {
        // Silence would leave the requester waiting on a ticket forever.
        let team = team();
        let health = HealthState::new("test");
        let spec = spec("bob");

        let brain: Arc<dyn crate::llm::engine::Brain> =
            Arc::new(ScriptedBrain::always_failing("m", "401 denied"));
        let (worker, handle) =
            Worker::new(spec.clone(), agent_for(brain, ToolRegistry::new()), health);
        let worker = worker.with_team(Arc::clone(&team));
        team.register(
            spec.member(),
            Some(Arc::clone(&handle) as Arc<dyn TaskSink>),
        );

        let boss = Member {
            id: InstanceId::generate("boss"),
            name: "boss".into(),
            role: "leader".into(),
            description: String::new(),
            skills: vec![],
        };
        team.register(boss.clone(), None);
        let (token, joined) = start(worker);

        team.delegate(&boss, "bob", "do the impossible")
            .await
            .unwrap();

        let mut mail = Vec::new();
        for _ in 0..50 {
            mail = team.drain_inbox("boss", 5);
            if !mail.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(mail.len(), 1);
        assert!(mail[0].body.contains("failed"), "{}", mail[0].body);
        assert!(mail[0].body.contains("401 denied"));

        token.cancel();
        joined.await.unwrap();
    }

    #[tokio::test]
    async fn a_stopping_worker_leaves_the_roster() {
        // Teammates must stop addressing a worker that can no longer answer.
        let team = team();
        let health = HealthState::new("test");
        let spec = spec("leaver");
        let (worker, _handle) = Worker::new(
            spec.clone(),
            agent_for(scripted("ok"), ToolRegistry::new()),
            health,
        );
        let worker = worker.with_team(Arc::clone(&team));
        team.register(spec.member(), None);
        assert_eq!(team.len(), 1);

        let (token, joined) = start(worker);
        token.cancel();
        joined.await.unwrap();

        assert_eq!(team.len(), 0, "the roster must not keep ghosts");
    }

    // -----------------------------------------------------------------
    // Concurrency bound
    // -----------------------------------------------------------------

    #[tokio::test]
    async fn the_shared_permit_bounds_simultaneous_runs_across_workers() {
        // Peak memory is set by how many conversation histories exist at once,
        // which is a process-wide question, not a per-worker one.
        let health = HealthState::new("test");
        let permits = Arc::new(Semaphore::new(1));
        let gate = Arc::new(Gate::default());

        let (first, first_handle) = Worker::new(
            spec("a"),
            gated_agent(Arc::clone(&gate), 20),
            Arc::clone(&health),
        );
        let (second, second_handle) = Worker::new(
            spec("b"),
            agent_for(scripted("quick"), ToolRegistry::new()),
            Arc::clone(&health),
        );

        let (t1, j1) = start(first.with_concurrency(Arc::clone(&permits)));
        let (t2, j2) = start(second.with_concurrency(Arc::clone(&permits)));

        first_handle
            .submit(Assignment::new("hog the permit", None))
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;

        let blocked = tokio::spawn({
            let handle = Arc::clone(&second_handle);
            async move { handle.execute("needs a permit", None).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !blocked.is_finished(),
            "the permit is held by the first worker"
        );

        // Release the first run; the second proceeds.
        first_handle.stop("done").await.unwrap();
        gate.open();

        let outcome = tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .expect("the permit must be released")
            .unwrap()
            .expect("runs");
        assert!(outcome.ok);

        t1.cancel();
        t2.cancel();
        j1.await.unwrap();
        j2.await.unwrap();
    }

    // -----------------------------------------------------------------
    // Routing
    // -----------------------------------------------------------------

    fn handle_for(name: &str, role: &str, accepts_external: bool) -> (Arc<WorkerHandle>, Worker) {
        let mut spec = spec(name);
        spec.role = role.into();
        spec.accepts_external = accepts_external;
        let (worker, handle) = Worker::new(
            spec,
            agent_for(scripted("ok"), ToolRegistry::new()),
            HealthState::new("test"),
        );
        (handle, worker)
    }

    #[test]
    fn routing_by_name_finds_the_worker() {
        let (a, _wa) = handle_for("alpha", "worker", true);
        let (b, _wb) = handle_for("beta", "worker", true);
        let pool = WorkerPool::new(vec![a, b]);

        assert_eq!(pool.route(Some("beta")).unwrap().name(), "beta");
        assert_eq!(pool.names(), vec!["alpha", "beta"]);
    }

    #[test]
    fn routing_by_role_finds_a_holder() {
        let (a, _wa) = handle_for("alpha", "researcher", true);
        let (b, _wb) = handle_for("beta", "reviewer", true);
        let pool = WorkerPool::new(vec![a, b]);

        assert_eq!(pool.route(Some("role:reviewer")).unwrap().name(), "beta");
        assert_eq!(pool.route(Some("role:RESEARCHER")).unwrap().name(), "alpha");
    }

    #[test]
    fn an_unroutable_target_names_the_workers_that_do_exist() {
        let (a, _wa) = handle_for("alpha", "worker", true);
        let pool = WorkerPool::new(vec![a]);

        let err = pool.route(Some("ghost")).expect_err("no such worker");
        assert!(
            err.to_string().contains("alpha"),
            "must list the real ones: {err}"
        );
    }

    #[test]
    fn untargeted_work_avoids_workers_that_opt_out() {
        // A team-only worker must not be handed externally triggered tasks.
        let (internal, _wi) = handle_for("internal", "helper", false);
        let (public, _wp) = handle_for("public", "worker", true);
        let pool = WorkerPool::new(vec![internal, public]);

        assert_eq!(pool.route(None).unwrap().name(), "public");
    }

    #[test]
    fn untargeted_work_goes_to_the_least_loaded_worker() {
        // Otherwise one slow run queues behind itself while a sibling idles.
        let (a, _wa) = handle_for("alpha", "worker", true);
        let (b, _wb) = handle_for("beta", "worker", true);

        a.submit(Assignment::new("first", None)).unwrap();
        a.submit(Assignment::new("second", None)).unwrap();
        b.submit(Assignment::new("only", None)).unwrap();

        let pool = WorkerPool::new(vec![a, b]);
        assert_eq!(pool.route(None).unwrap().name(), "beta");
    }

    #[test]
    fn a_pool_with_no_external_workers_says_so() {
        let (internal, _wi) = handle_for("internal", "helper", false);
        let pool = WorkerPool::new(vec![internal]);

        let err = pool.route(None).expect_err("nothing accepts external work");
        assert!(err.to_string().contains("no worker accepts"));
    }

    #[tokio::test]
    async fn the_pool_reports_every_worker_status() {
        let health = HealthState::new("test");
        let (worker, handle) = Worker::new(
            spec("reporter"),
            agent_for(scripted("ok"), ToolRegistry::new()),
            health,
        );
        let (token, joined) = start(worker);

        let pool = WorkerPool::new(vec![Arc::clone(&handle)]);
        let statuses = pool.statuses().await;

        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].name, "reporter");
        assert_eq!(statuses[0].state, "idle");
        assert_eq!(statuses[0].model, "m");

        token.cancel();
        joined.await.unwrap();
    }
}
