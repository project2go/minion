//! Offset bookkeeping for a consumer that finishes messages out of order.
//!
//! **This module is the reason [F2] is safe.** The finding itself is one line:
//! the Kafka trigger awaited each agent run inline, so it held a concurrency of
//! one no matter how many worker replicas were configured -- 2.00 runs/s where
//! the REST path measured 12.35 on the same binary and the same workload.
//! Spawning each message onto a task fixes the throughput and breaks the offset
//! model, because committing out of completion order loses data: if message 5
//! finishes before message 3 and you commit 5, a crash loses 3.
//!
//! So completion is tracked per partition and only the **contiguous prefix** is
//! ever committed. Complete 1, 2 and 4, and the committed offset is 2 -- 3 is
//! still outstanding, so 4 cannot be acknowledged, and a crash replays 3 and 4.
//! That is at-least-once, which is the semantics the trigger already documented
//! and deliberately chose: agent runs are not idempotent, so duplicate work is
//! recoverable and lost work is not.
//!
//! Entirely unit-testable without a broker, which is the point: the risk in
//! Phase 3 is concentrated here, not in the agent runtime.
//!
//! [F2]: ../../../docs/optimization-plan.md

use std::collections::{BTreeMap, BTreeSet};

/// Per-partition high-water-mark tracking.
///
/// Keyed by `(topic, partition)` because a consumer may be subscribed to
/// several topics and a rebalance can hand it any subset of partitions.
#[derive(Debug, Default)]
pub struct OffsetTracker {
    partitions: BTreeMap<(String, i32), PartitionProgress>,
}

/// What has been handed out and what has come back, for one partition.
#[derive(Debug, Default)]
struct PartitionProgress {
    /// Offsets dispatched to a task and not yet completed.
    in_flight: BTreeSet<i64>,
    /// Offsets completed but not yet part of the contiguous prefix.
    completed: BTreeSet<i64>,
    /// Highest offset whose predecessors are all done. `None` until the first
    /// contiguous run exists.
    committed: Option<i64>,
    /// Lowest offset ever *dispatched* on this partition.
    ///
    /// This is where the prefix begins, and it must come from dispatch rather
    /// than from completion: a consumer joining a group is handed a partition
    /// at whatever offset the group had reached, so the prefix cannot be
    /// assumed to start at zero -- but deriving it from the lowest *completed*
    /// offset would let an out-of-order completion declare itself the start of
    /// the prefix while earlier messages were still in flight, which is exactly
    /// the data loss this type exists to prevent.
    base: Option<i64>,
}

impl OffsetTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `offset` has been dispatched and is being worked on.
    pub fn started(&mut self, topic: &str, partition: i32, offset: i64) {
        let progress = self.entry(topic, partition);
        progress.in_flight.insert(offset);
        progress.base = Some(match progress.base {
            Some(base) => base.min(offset),
            None => offset,
        });
    }

    /// Record that `offset` has finished, and return the offset that may now be
    /// committed -- if the completion extended the contiguous prefix.
    ///
    /// Returns `None` when a gap remains, which is the case that makes this
    /// module necessary. The returned value is the **last processed offset**;
    /// callers targeting Kafka's "next offset to read" convention add one.
    pub fn finished(&mut self, topic: &str, partition: i32, offset: i64) -> Option<i64> {
        let progress = self.entry(topic, partition);
        progress.in_flight.remove(&offset);
        progress.completed.insert(offset);

        let mut advanced = None;
        loop {
            // The next offset that would extend the prefix. Before anything
            // has been committed the prefix starts at `base` -- the lowest
            // offset this consumer was ever handed on this partition.
            let next = match (progress.committed, progress.base) {
                (Some(committed), _) => committed + 1,
                (None, Some(base)) => base,
                // Nothing was ever dispatched here, so nothing can complete.
                (None, None) => break,
            };
            if !progress.completed.remove(&next) {
                break;
            }
            progress.committed = Some(next);
            advanced = Some(next);
        }
        advanced
    }

    /// Highest committable offset for a partition, if any.
    pub fn committable(&self, topic: &str, partition: i32) -> Option<i64> {
        self.partitions
            .get(&(topic.to_string(), partition))
            .and_then(|progress| progress.committed)
    }

    /// Every partition's committable offset, for the final commit at shutdown.
    pub fn all_committable(&self) -> Vec<(String, i32, i64)> {
        self.partitions
            .iter()
            .filter_map(|((topic, partition), progress)| {
                progress
                    .committed
                    .map(|offset| (topic.clone(), *partition, offset))
            })
            .collect()
    }

    /// Messages dispatched and not yet finished, across every partition.
    ///
    /// Shutdown drains to zero before the final commit, so nothing in flight is
    /// acknowledged as done.
    pub fn in_flight(&self) -> usize {
        self.partitions
            .values()
            .map(|progress| progress.in_flight.len())
            .sum()
    }

    /// Forget a partition that a rebalance took away.
    ///
    /// Keeping it would let a stale prefix be committed for a partition another
    /// consumer now owns.
    pub fn revoke(&mut self, topic: &str, partition: i32) {
        self.partitions.remove(&(topic.to_string(), partition));
    }

    fn entry(&mut self, topic: &str, partition: i32) -> &mut PartitionProgress {
        self.partitions
            .entry((topic.to_string(), partition))
            .or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: &str = "agent.input";

    #[test]
    fn offsets_commit_only_the_contiguous_prefix() {
        // **The test that makes concurrent consumption safe to ship.**
        // Completing 1, 2 and 4 must commit 2, never 4: message 3 is still in
        // flight, and committing past it would lose it on a crash.
        let mut tracker = OffsetTracker::new();
        for offset in 1..=4 {
            tracker.started(T, 0, offset);
        }

        assert_eq!(tracker.finished(T, 0, 1), Some(1));
        assert_eq!(tracker.finished(T, 0, 2), Some(2));
        assert_eq!(
            tracker.finished(T, 0, 4),
            None,
            "4 completed, but 3 has not; the prefix cannot advance"
        );
        assert_eq!(tracker.committable(T, 0), Some(2));

        // 3 arrives and unblocks both it and the already-finished 4.
        assert_eq!(tracker.finished(T, 0, 3), Some(4));
        assert_eq!(tracker.committable(T, 0), Some(4));
    }

    #[test]
    fn completing_in_reverse_order_commits_nothing_until_the_first_arrives() {
        // The worst case for a concurrent consumer: the oldest message is the
        // slowest, which is exactly what a long agent run looks like.
        let mut tracker = OffsetTracker::new();
        for offset in 10..=13 {
            tracker.started(T, 0, offset);
        }

        assert_eq!(tracker.finished(T, 0, 13), None);
        assert_eq!(tracker.finished(T, 0, 12), None);
        assert_eq!(tracker.finished(T, 0, 11), None);
        assert_eq!(
            tracker.committable(T, 0),
            None,
            "nothing may be acknowledged while the oldest message is outstanding"
        );

        assert_eq!(
            tracker.finished(T, 0, 10),
            Some(13),
            "the whole run collapses at once when the gap closes"
        );
    }

    #[test]
    fn a_partition_mid_stream_starts_from_its_first_completion() {
        // A consumer joining a group is handed a partition at whatever offset
        // the group had reached. Assuming the prefix starts at zero would
        // deadlock the tracker forever.
        let mut tracker = OffsetTracker::new();
        tracker.started(T, 3, 40_001);
        tracker.started(T, 3, 40_002);

        assert_eq!(tracker.finished(T, 3, 40_001), Some(40_001));
        assert_eq!(tracker.finished(T, 3, 40_002), Some(40_002));
    }

    #[test]
    fn partitions_are_tracked_independently() {
        // A gap on partition 0 must not hold back partition 1, or one slow
        // message stalls the commit of an unrelated partition.
        let mut tracker = OffsetTracker::new();
        tracker.started(T, 0, 1);
        tracker.started(T, 0, 2);
        tracker.started(T, 1, 1);

        assert_eq!(tracker.finished(T, 0, 2), None, "0:1 is still outstanding");
        assert_eq!(tracker.finished(T, 1, 1), Some(1), "partition 1 is clear");

        assert_eq!(tracker.committable(T, 0), None);
        assert_eq!(tracker.committable(T, 1), Some(1));
    }

    #[test]
    fn in_flight_counts_what_shutdown_must_wait_for() {
        let mut tracker = OffsetTracker::new();
        tracker.started(T, 0, 1);
        tracker.started(T, 0, 2);
        tracker.started(T, 1, 7);
        assert_eq!(tracker.in_flight(), 3);

        tracker.finished(T, 0, 1);
        assert_eq!(tracker.in_flight(), 2);
    }

    #[test]
    fn a_revoked_partition_is_forgotten() {
        // After a rebalance another consumer owns it; committing our stale
        // prefix would move its group offset backwards.
        let mut tracker = OffsetTracker::new();
        tracker.started(T, 0, 1);
        tracker.finished(T, 0, 1);
        assert_eq!(tracker.committable(T, 0), Some(1));

        tracker.revoke(T, 0);
        assert_eq!(tracker.committable(T, 0), None);
        assert!(tracker.all_committable().is_empty());
    }

    #[test]
    fn every_partition_is_reported_for_the_final_commit() {
        let mut tracker = OffsetTracker::new();
        tracker.started(T, 0, 5);
        tracker.started(T, 1, 9);
        tracker.finished(T, 0, 5);
        tracker.finished(T, 1, 9);

        let mut all = tracker.all_committable();
        all.sort();
        assert_eq!(
            all,
            vec![(T.to_string(), 0, 5), (T.to_string(), 1, 9)],
            "shutdown must commit every partition it made progress on"
        );
    }

    #[test]
    fn a_duplicate_completion_is_harmless() {
        // At-least-once delivery means a redelivered message can complete
        // twice; the tracker must not advance past a gap because of it.
        let mut tracker = OffsetTracker::new();
        tracker.started(T, 0, 1);
        tracker.started(T, 0, 2);
        assert_eq!(tracker.finished(T, 0, 1), Some(1));
        assert_eq!(tracker.finished(T, 0, 1), None, "already counted");
        assert_eq!(tracker.committable(T, 0), Some(1));
    }
}
