//! Tracks which Kafka offsets are safe to commit when tasks finish out of
//! order.
//!
//! A worker runs many tasks at once, and a fast task can finish before a slow
//! one that was read earlier. Committing the fast task's offset would tell
//! Kafka the slow one is done too, so a crash would silently drop it. The
//! committable offset is therefore the lowest offset still in flight (or one
//! past the highest seen, when nothing is in flight).

use std::collections::{BTreeSet, HashMap};

#[derive(Debug, Default)]
pub struct OffsetTracker {
    partitions: HashMap<i32, Partition>,
}

#[derive(Debug)]
struct Partition {
    in_flight: BTreeSet<i64>,
    /// One past the highest offset started.
    next: i64,
    /// The last offset handed out for committing.
    committed: i64,
}

impl OffsetTracker {
    pub fn start(&mut self, partition: i32, offset: i64) {
        // The first offset read is where the group's committed position
        // already is, so it counts as committed.
        let fresh = || Partition { in_flight: BTreeSet::new(), next: offset, committed: offset };
        let p = self.partitions.entry(partition).or_insert_with(fresh);
        // Offsets only go backwards when the partition was re-read from its
        // committed position (a rebalance gave it back). Tasks still running
        // from before will be redelivered, so their bookkeeping is dropped.
        if offset < p.next {
            *p = fresh();
        }
        p.in_flight.insert(offset);
        p.next = offset + 1;
    }

    /// Marks a task finished. Returns the offset to commit (the next offset
    /// to read) if it moved forward.
    pub fn finish(&mut self, partition: i32, offset: i64) -> Option<i64> {
        let p = self.partitions.get_mut(&partition)?;
        if !p.in_flight.remove(&offset) {
            return None; // from before a reset; nothing to do
        }
        let committable = p.in_flight.first().copied().unwrap_or(p.next);
        (committable > p.committed).then(|| {
            p.committed = committable;
            committable
        })
    }

    pub fn in_flight(&self) -> usize {
        self.partitions.values().map(|p| p.in_flight.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn commits_only_up_to_the_oldest_unfinished_task() {
        let mut t = OffsetTracker::default();
        for o in 10..13 {
            t.start(0, o);
        }
        assert_eq!(t.finish(0, 12), None, "10 and 11 still running");
        assert_eq!(t.finish(0, 10), Some(11));
        assert_eq!(t.finish(0, 11), Some(13));
        assert_eq!(t.in_flight(), 0);
    }

    #[test]
    fn partitions_are_independent_and_rewinds_reset() {
        let mut t = OffsetTracker::default();
        t.start(0, 5);
        t.start(1, 100);
        assert_eq!(t.finish(1, 100), Some(101));
        t.start(0, 3); // partition 0 re-read from offset 3
        assert_eq!(t.finish(0, 5), None, "pre-rewind task is ignored");
        assert_eq!(t.finish(0, 3), Some(4));
    }

    #[derive(Debug, Clone)]
    enum Op {
        Start,
        Finish(usize),
    }

    proptest! {
        /// Whatever order tasks finish in, a committed offset never passes
        /// an unfinished task, never goes backwards, and ends one past the
        /// last offset once everything is done.
        #[test]
        fn never_commits_past_unfinished_work(
            gaps in prop::collection::vec(1i64..4, 1..60),
            ops in prop::collection::vec(prop_oneof![Just(Op::Start), (0usize..64).prop_map(Op::Finish)], 1..200),
        ) {
            let offsets: Vec<i64> = gaps.iter().scan(0i64, |acc, g| { *acc += g; Some(*acc) }).collect();
            let mut t = OffsetTracker::default();
            let mut started = 0usize;
            let mut running: Vec<i64> = Vec::new();
            let mut last_commit = 0i64;
            let mut check = |commit: Option<i64>, running: &Vec<i64>| {
                if let Some(c) = commit {
                    prop_assert!(c > last_commit);
                    prop_assert!(running.iter().all(|&o| o >= c), "committed {c} past a running task");
                    last_commit = c;
                }
                Ok(())
            };
            let ops = ops.into_iter().chain(std::iter::repeat_n(Op::Start, offsets.len()));
            for op in ops {
                match op {
                    Op::Start if started < offsets.len() => {
                        t.start(0, offsets[started]);
                        running.push(offsets[started]);
                        started += 1;
                    }
                    Op::Finish(i) if !running.is_empty() => {
                        let o = running.remove(i % running.len());
                        let c = t.finish(0, o);
                        check(c, &running)?;
                    }
                    _ => {}
                }
            }
            while let Some(o) = running.pop() {
                let c = t.finish(0, o);
                check(c, &running)?;
            }
            prop_assert_eq!(last_commit, offsets.last().unwrap() + 1);
        }
    }
}
