//! Minion -- headless agentic tool-calling runtime.
//!
//! Bootstrap order matters and is deliberate:
//!   1. `.env` -> environment, so config layering sees dotenv values.
//!   2. Logging, so every later failure is actually observable.
//!   3. Config, validated up front rather than at first use.
//!   4. Runtime wiring (tools, brain), which is where slow/faulty deps surface.
//!   5. Triggers, all sharing one `AppState` and one shutdown token.

use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clap::{Parser, Subcommand};
use minion::config::Config;
use minion::monitor::health;
use minion::runtime::AppState;
use minion::triggers::{cli, cron, kafka, rest};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::prelude::*;

#[derive(Parser)]
#[command(
    name = "minion",
    version,
    about = "Headless agentic tool-calling runtime",
    long_about = "Runs an LLM ReAct loop over a set of typed Rust tools. \
                  Triggered from the CLI, Kafka, HTTP, or a cron schedule."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Execute a single prompt and exit.
    Run {
        /// The task for the agent.
        #[arg(short, long)]
        prompt: String,

        /// Correlation id echoed in the output envelope.
        #[arg(long)]
        correlation_id: Option<String>,

        /// Route to a named worker, or `role:<role>`.
        #[arg(long)]
        worker: Option<String>,

        /// Emit the full JSON envelope instead of just the answer.
        #[arg(long)]
        json: bool,
    },

    /// Run as a daemon with the configured triggers (Kafka / REST / cron).
    Serve {
        /// Enable the Kafka consumer regardless of configuration.
        #[arg(long)]
        kafka: bool,
        /// Enable the HTTP trigger API regardless of configuration.
        #[arg(long)]
        api: bool,
        /// Enable the cron scheduler regardless of configuration.
        #[arg(long)]
        cron: bool,
    },

    /// Validate configuration and report the assembled toolbelt, then exit.
    ///
    /// Intended as a container `readinessProbe`-style preflight and as a fast
    /// way to catch a bad deploy before it starts consuming a topic.
    Check,
}

fn init_logging(config: &Config) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(&config.observability.log_filter));

    // JSON for production log pipelines; pretty text for humans. No TUI, no
    // progress bars, no ANSI art -- this process may well log to a file.
    let registry = tracing_subscriber::registry().with(filter);
    if config.observability.json_logs {
        registry
            .with(
                tracing_subscriber::fmt::layer()
                    .json()
                    .flatten_event(true)
                    .with_current_span(true)
                    .with_ansi(false),
            )
            .init();
    } else {
        registry
            .with(tracing_subscriber::fmt::layer().with_target(true))
            .init();
    }
}

/// Build the tokio runtime from configuration.
///
/// Sized explicitly rather than by tokio's default of one worker thread per
/// visible core: a container with a one-core CPU quota on a large host would
/// otherwise spawn dozens of threads, each with its own stack, and win nothing
/// for the memory. `#[tokio::main]` cannot express that, so the runtime is
/// built by hand after configuration is known.
fn build_runtime(config: &Config) -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .worker_threads(config.runtime.effective_worker_threads())
        .max_blocking_threads(config.runtime.max_blocking_threads.max(1))
        .thread_name("minion")
        .enable_all();
    builder.build()
}

fn main() -> ExitCode {
    // Absent `.env` is normal in production, where config comes from the
    // orchestrator; only a malformed one is worth mentioning.
    if let Err(error) = dotenvy::dotenv()
        && !error.not_found()
    {
        eprintln!("warning: could not load .env: {error}");
    }

    let cli = Cli::parse();

    let config = match Config::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("configuration error: {error}");
            return ExitCode::FAILURE;
        }
    };

    init_logging(&config);

    let runtime = match build_runtime(&config) {
        Ok(runtime) => runtime,
        Err(error) => {
            error!(%error, "could not start the async runtime");
            return ExitCode::FAILURE;
        }
    };

    runtime.block_on(async move {
        match run(cli, config).await {
            Ok(code) => code,
            Err(error) => {
                error!(%error, "fatal");
                ExitCode::FAILURE
            }
        }
    })
}

async fn run(cli: Cli, config: Config) -> minion::Result<ExitCode> {
    match cli.command {
        Command::Check => {
            // Build everything, report, and exit -- without consuming a topic,
            // binding a port, or spending a token. The workers are built and
            // then dropped unstarted, which is what makes this a real preflight
            // rather than a config parse.
            let (state, workers) = AppState::build(config).await?;
            info!(
                instance = %state.instance,
                models = ?state.models.names(),
                workers = ?state.pool.names(),
                "configuration is valid"
            );

            println!("ok: configuration valid");
            println!("instance: {}", state.instance);
            println!("models:");
            for model in state.models.describe().as_array().into_iter().flatten() {
                println!(
                    "  - {} -> {} {} {}",
                    model["name"].as_str().unwrap_or("?"),
                    model["model"].as_str().unwrap_or("?"),
                    model["roles"],
                    model["description"].as_str().unwrap_or(""),
                );
            }
            println!("workers:");
            for worker in &workers {
                let spec = worker.spec();
                println!("  - {} (role: {}, id: {})", spec.name, spec.role, spec.id);
            }
            Ok(ExitCode::SUCCESS)
        }

        Command::Run {
            prompt,
            correlation_id,
            worker,
            json,
        } => {
            let (state, workers) = AppState::build(config).await?;
            let tasks = state.spawn_workers(workers);
            state.health.set_ready();

            let outcome = cli::run_once(&state, prompt, correlation_id, worker.as_deref()).await;
            println!("{}", cli::render(&outcome, json));

            // Stop the workers before flushing so nothing is still producing.
            state.shutdown.cancel();
            let _ = tokio::time::timeout(Duration::from_secs(5), futures::future::join_all(tasks))
                .await;
            flush(&state).await;

            Ok(if cli::exit_code(&outcome) == 0 {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }

        Command::Serve { kafka, api, cron } => {
            let mut config = config;
            // CLI flags are an override, never a downgrade: a flag can turn a
            // trigger on, but omitting it does not turn off what config enabled.
            config.kafka.enabled |= kafka;
            config.server.enabled |= api;
            config.cron.enabled |= cron;

            if !config.has_any_daemon_trigger() {
                return Err(minion::MinionError::Config(
                    "no triggers enabled: pass --kafka/--api/--cron or set them in configuration"
                        .into(),
                ));
            }

            serve(config).await
        }
    }
}

/// Daemon mode: start every enabled trigger, then wait for a signal.
async fn serve(config: Config) -> minion::Result<ExitCode> {
    let (state, workers) = AppState::build(config).await?;
    let shutdown = state.shutdown.clone();

    // A trigger that dies is not a degraded process, it is a useless one: the
    // agent would keep passing every health check while nothing could reach it.
    // Each trigger therefore brings the process down on failure, so an
    // orchestrator restarts it or an operator is paged.
    let failed = Arc::new(AtomicBool::new(false));

    // Workers first: triggers must never route to a queue nobody is draining.
    let mut tasks: Vec<tokio::task::JoinHandle<()>> = state.spawn_workers(workers);

    // --- health server: always on -----------------------------------------
    // Started before the triggers so an orchestrator can observe the process
    // during a slow startup instead of killing it.
    {
        let bind = state.config.server.health_bind.clone();
        let health_state = Arc::clone(&state.health);
        let source: Arc<dyn health::StatusSource> = Arc::new(state.clone());
        let token = shutdown.clone();
        let failed = Arc::clone(&failed);
        tasks.push(tokio::spawn(async move {
            if let Err(error) =
                health::serve_with_status(&bind, health_state, Some(source), token.clone()).await
            {
                // Losing the health surface means an orchestrator can no longer
                // tell whether this process is alive -- which is worse than
                // being dead, because nothing will replace it.
                error!(%error, "health server terminated");
                failed.store(true, Ordering::SeqCst);
                token.cancel();
            }
        }));
    }

    // --- heartbeat ---------------------------------------------------------
    {
        let publisher = if state.config.kafka.publish_heartbeat {
            state
                .publisher
                .clone()
                .map(|p| (p, state.config.kafka.monitor_topic.clone()))
        } else {
            None
        };
        let health_state = Arc::clone(&state.health);
        let period = Duration::from_secs(state.config.observability.heartbeat_secs);
        let source: Arc<dyn health::StatusSource> = Arc::new(state.clone());
        let token = shutdown.clone();
        tasks.push(tokio::spawn(async move {
            health::heartbeat_with_status(health_state, period, publisher, Some(source), token)
                .await;
        }));
    }

    // --- kafka consumer ----------------------------------------------------
    if state.config.kafka.enabled {
        let state = state.clone();
        let token = shutdown.clone();
        let failed = Arc::clone(&failed);
        tasks.push(tokio::spawn(async move {
            if let Err(error) = kafka::run(state, token.clone()).await {
                error!(%error, "kafka trigger terminated");
                failed.store(true, Ordering::SeqCst);
                token.cancel();
            }
        }));
    }

    // --- rest api ----------------------------------------------------------
    if state.config.server.enabled {
        let state = state.clone();
        let token = shutdown.clone();
        let failed = Arc::clone(&failed);
        tasks.push(tokio::spawn(async move {
            if let Err(error) = rest::serve(state, token.clone()).await {
                error!(%error, "rest trigger terminated");
                failed.store(true, Ordering::SeqCst);
                token.cancel();
            }
        }));
    }

    // --- cron --------------------------------------------------------------
    if state.config.cron.enabled {
        let state = state.clone();
        let token = shutdown.clone();
        let failed = Arc::clone(&failed);
        tasks.push(tokio::spawn(async move {
            if let Err(error) = cron::run(state, token.clone()).await {
                error!(%error, "cron trigger terminated");
                failed.store(true, Ordering::SeqCst);
                token.cancel();
            }
        }));
    }

    // Everything is wired: start accepting traffic.
    state.health.set_ready();
    info!(
        service = %state.config.service_name,
        instance = %state.instance,
        workers = ?state.pool.names(),
        kafka = state.config.kafka.enabled,
        api = state.config.server.enabled,
        cron = state.config.cron.enabled,
        "minion ready"
    );

    // Either a signal, or a trigger that could not keep running.
    tokio::select! {
        _ = health::shutdown_signal() => {}
        _ = shutdown.cancelled() => warn!("a subsystem failed; shutting down"),
    }

    // Fail readiness first so the load balancer stops sending work *before*
    // the triggers start tearing down.
    info!("shutting down; draining");
    state.health.begin_drain();
    shutdown.cancel();

    let grace = Duration::from_secs(state.config.observability.shutdown_grace_secs);
    match tokio::time::timeout(grace, futures::future::join_all(tasks)).await {
        Ok(_) => info!("all tasks drained cleanly"),
        Err(_) => warn!(
            grace_secs = grace.as_secs(),
            "grace period expired; forcing shutdown"
        ),
    }

    flush(&state).await;

    if failed.load(Ordering::SeqCst) {
        error!("exiting non-zero: a subsystem failed");
        return Ok(ExitCode::FAILURE);
    }
    info!("goodbye");
    Ok(ExitCode::SUCCESS)
}

/// Flush buffered Kafka messages so a terminating process does not drop
/// already-computed results.
async fn flush(state: &AppState) {
    if let Some(publisher) = &state.publisher
        && let Err(error) = publisher.flush(Duration::from_secs(10))
    {
        warn!(%error, "kafka flush failed; some results may be lost");
    }
}
