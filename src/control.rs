//! Steering a run that is already in flight.
//!
//! An agent that can only be started and waited for is not operable. Real
//! incidents need a worker to be paused while a dependency is drained, stopped
//! when its task turns out to be wrong, or preempted by something more urgent
//! -- and none of those can wait for a twelve-turn run to finish on its own.
//!
//! The mechanism is a shared [`RunControl`] that the ReAct loop consults at
//! turn boundaries. Turn boundaries, specifically, because that is where the
//! agent's state is consistent: no tool call is half-executed, and the
//! conversation history is a valid transcript that can be resumed or discarded.
//! Interrupting mid-tool would risk stopping between a write and its
//! confirmation, which is exactly the state an operator cannot reason about.
//!
//! The same struct carries the progress timestamp the watchdog reads, because
//! "when did this run last do something" and "may this run continue" are
//! answered at the same points in the loop.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::Serialize;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::error::{MinionError, Result};

/// What a run is currently doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// Executing normally.
    Running,
    /// Held at a turn boundary, waiting to be resumed.
    Paused,
    /// Asked to stop; the loop returns at its next checkpoint.
    Stopping,
}

/// Shared steering handle for one run.
///
/// Cheap to clone by `Arc`; the loop holds one and the worker's command handler
/// holds another.
#[derive(Debug)]
pub struct RunControl {
    state: watch::Sender<RunState>,
    /// Why the run was stopped, so the outcome says "operator stop", not just
    /// "cancelled".
    reason: Mutex<Option<String>>,
    /// Base for the progress clock. Elapsed-millis-since-base is stored in an
    /// atomic so that recording progress on the hot path takes no lock.
    base: Instant,
    last_progress_ms: AtomicU64,
}

impl Default for RunControl {
    fn default() -> Self {
        Self::new()
    }
}

impl RunControl {
    pub fn new() -> Self {
        Self {
            state: watch::Sender::new(RunState::Running),
            reason: Mutex::new(None),
            base: Instant::now(),
            last_progress_ms: AtomicU64::new(0),
        }
    }

    pub fn state(&self) -> RunState {
        *self.state.borrow()
    }

    pub fn is_paused(&self) -> bool {
        self.state() == RunState::Paused
    }

    pub fn is_stopping(&self) -> bool {
        self.state() == RunState::Stopping
    }

    /// Why the run is stopping, when it is.
    pub fn reason(&self) -> Option<String> {
        self.reason.lock().expect("reason mutex poisoned").clone()
    }

    /// Hold the run at its next turn boundary.
    ///
    /// A stopping run is not re-paused: stop is terminal, and letting a pause
    /// override it would leave a run that nobody can finish.
    pub fn pause(&self) {
        self.state.send_if_modified(|state| {
            if *state == RunState::Running {
                *state = RunState::Paused;
                true
            } else {
                false
            }
        });
    }

    /// Release a paused run.
    pub fn resume(&self) {
        self.state.send_if_modified(|state| {
            if *state == RunState::Paused {
                *state = RunState::Running;
                true
            } else {
                false
            }
        });
    }

    /// Ask the run to end at its next checkpoint.
    ///
    /// Also wakes a paused run, so "pause, then stop" does not deadlock -- an
    /// operator who pauses a worker and then decides to kill the task should
    /// not have to resume it first.
    pub fn stop(&self, reason: impl Into<String>) {
        *self.reason.lock().expect("reason mutex poisoned") = Some(reason.into());
        self.state.send_replace(RunState::Stopping);
    }

    /// Record that the run just made progress.
    pub fn mark_progress(&self) {
        self.last_progress_ms
            .store(self.base.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    /// How long since the run last made progress.
    pub fn idle_for(&self) -> Duration {
        let last = self.last_progress_ms.load(Ordering::Relaxed);
        self.base
            .elapsed()
            .saturating_sub(Duration::from_millis(last))
    }

    /// Whether this run looks wedged.
    ///
    /// A paused run is never stalled however long it sits: it is waiting on an
    /// operator by design, and a watchdog that killed paused workers would make
    /// the pause control useless. Only a *running* run that has stopped
    /// reaching checkpoints is wedged.
    pub fn is_stalled(&self, limit: Duration) -> bool {
        self.state() == RunState::Running && self.idle_for() >= limit
    }

    /// A turn boundary: the one place a run may be steered.
    ///
    /// Returns `Err(Cancelled)` if the run should end, blocks while paused, and
    /// records progress otherwise.
    pub async fn checkpoint(&self) -> Result<()> {
        let mut rx = self.state.subscribe();
        loop {
            let state = *rx.borrow_and_update();
            match state {
                RunState::Stopping => {
                    return Err(MinionError::Cancelled(
                        self.reason().unwrap_or_else(|| "stopped".into()),
                    ));
                }
                RunState::Running => {
                    self.mark_progress();
                    return Ok(());
                }
                RunState::Paused => {
                    if rx.changed().await.is_err() {
                        // The sender is gone, which can only mean the owning
                        // worker is being torn down.
                        return Err(MinionError::Cancelled("control channel closed".into()));
                    }
                }
            }
        }
    }

    /// Ready this control for the next task.
    ///
    /// A *stop* applies to the task, not to the worker: an operator who kills a
    /// bad task should not have to restart the container. A *pause* is the
    /// opposite -- it is a statement about the worker, so it survives into the
    /// next task and the run holds at its first checkpoint.
    pub fn begin_task(&self) {
        let cleared = self.state.send_if_modified(|state| {
            if *state == RunState::Stopping {
                *state = RunState::Running;
                true
            } else {
                false
            }
        });
        if cleared {
            *self.reason.lock().expect("reason mutex poisoned") = None;
        }
        self.mark_progress();
    }

    /// Ready this control for another task, clearing a pause as well.
    pub fn reset(&self) {
        *self.reason.lock().expect("reason mutex poisoned") = None;
        self.state.send_replace(RunState::Running);
        self.mark_progress();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn a_running_control_lets_every_checkpoint_through() {
        let control = RunControl::new();
        assert_eq!(control.state(), RunState::Running);
        for _ in 0..5 {
            control.checkpoint().await.expect("running");
        }
    }

    #[tokio::test]
    async fn stopping_makes_the_next_checkpoint_cancel_with_a_reason() {
        // "cancelled" alone sends an operator to the logs; the reason is what
        // makes the outcome self-explaining.
        let control = RunControl::new();
        control.stop("operator requested stop");

        let err = control.checkpoint().await.expect_err("must cancel");
        assert!(matches!(err, MinionError::Cancelled(_)));
        assert!(err.to_string().contains("operator requested stop"));
        assert_eq!(control.state(), RunState::Stopping);
    }

    #[tokio::test(start_paused = true)]
    async fn a_paused_run_blocks_at_the_checkpoint_until_resumed() {
        let control = Arc::new(RunControl::new());
        control.pause();

        let waiter = tokio::spawn({
            let control = Arc::clone(&control);
            async move { control.checkpoint().await }
        });

        // Give the task a chance to reach the checkpoint and block there.
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished(), "must be held at the boundary");

        control.resume();
        waiter
            .await
            .expect("task joins")
            .expect("resumed runs continue");
        assert_eq!(control.state(), RunState::Running);
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_a_paused_run_does_not_deadlock() {
        // An operator who pauses a worker and then kills the task must not have
        // to resume it first.
        let control = Arc::new(RunControl::new());
        control.pause();

        let waiter = tokio::spawn({
            let control = Arc::clone(&control);
            async move { control.checkpoint().await }
        });

        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());

        control.stop("cancelled while paused");
        let result = waiter.await.expect("task joins");
        assert!(matches!(result, Err(MinionError::Cancelled(_))));
    }

    #[tokio::test]
    async fn pause_cannot_override_stop() {
        // Otherwise a pause arriving after a stop leaves a run nobody finishes.
        let control = RunControl::new();
        control.stop("done here");
        control.pause();

        assert_eq!(control.state(), RunState::Stopping);
        assert!(control.checkpoint().await.is_err());
    }

    #[tokio::test]
    async fn resuming_a_running_control_is_a_no_op() {
        let control = RunControl::new();
        control.resume();
        assert_eq!(control.state(), RunState::Running);
        control.checkpoint().await.expect("still running");
    }

    #[tokio::test(start_paused = true)]
    async fn progress_is_recorded_at_every_checkpoint() {
        let control = RunControl::new();
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(control.idle_for() >= Duration::from_secs(30));

        control.checkpoint().await.expect("running");
        assert!(
            control.idle_for() < Duration::from_secs(1),
            "the checkpoint should have reset the progress clock"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_run_that_stops_making_progress_reads_as_stalled() {
        let control = RunControl::new();
        control.mark_progress();

        tokio::time::advance(Duration::from_secs(59)).await;
        assert!(!control.is_stalled(Duration::from_secs(60)));

        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(control.is_stalled(Duration::from_secs(60)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_paused_run_is_never_reported_as_stalled() {
        // A pause is an operator decision, not a wedge; killing paused workers
        // would make the pause control useless.
        let control = Arc::new(RunControl::new());
        control.pause();

        let waiter = tokio::spawn({
            let control = Arc::clone(&control);
            async move { control.checkpoint().await }
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(3_600)).await;
        tokio::task::yield_now().await;

        assert!(
            !control.is_stalled(Duration::from_secs(60)),
            "idle for {:?}",
            control.idle_for()
        );

        // But once it is running again and still silent, the watchdog must see
        // it -- pausing must not grant permanent immunity.
        control.resume();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(3_600)).await;
        assert!(control.is_stalled(Duration::from_secs(60)));

        control.stop("cleanup");
        let _ = waiter.await;
    }

    #[tokio::test]
    async fn reset_readies_a_control_for_the_next_task() {
        let control = RunControl::new();
        control.stop("first task cancelled");
        assert!(control.checkpoint().await.is_err());

        control.reset();

        assert_eq!(control.state(), RunState::Running);
        assert_eq!(control.reason(), None, "a stale reason would mislead");
        control.checkpoint().await.expect("ready for new work");
    }

    #[tokio::test]
    async fn beginning_a_task_clears_a_stop_but_not_a_pause() {
        // Stop applies to the task; pause applies to the worker.
        let control = RunControl::new();
        control.stop("that task was wrong");
        control.begin_task();
        assert_eq!(control.state(), RunState::Running);
        assert_eq!(control.reason(), None);
        control.checkpoint().await.expect("ready for new work");

        control.pause();
        control.begin_task();
        assert_eq!(
            control.state(),
            RunState::Paused,
            "a paused worker must not quietly start the next task"
        );
    }

    #[tokio::test]
    async fn state_is_serializable_for_status_endpoints() {
        let control = RunControl::new();
        assert_eq!(
            serde_json::to_value(control.state()).unwrap(),
            serde_json::json!("running")
        );
        control.pause();
        assert_eq!(
            serde_json::to_value(control.state()).unwrap(),
            serde_json::json!("paused")
        );
    }
}
