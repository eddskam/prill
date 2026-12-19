//! Redis keys shared by the Orchestrator (which sets them) and the Workers
//! (which read them). They only save work: correctness never depends on
//! them, so both sides carry on when Redis is unavailable.

use std::fmt::Display;

/// How long flags and counters live. Far longer than any run's tasks stay
/// queued.
pub const TTL_SECS: u64 = 24 * 60 * 60;

/// Set when a run is cancelled: Workers skip its tasks instead of calling
/// the model. The run's results are closed by an in-band marker either way.
pub fn run_cancelled(run_id: impl Display) -> String {
    format!("run:{run_id}:cancelled")
}

/// How many times this attempt of a task has been delivered to a worker.
/// Kafka can't count redeliveries, so a message that kills every worker it
/// reaches would otherwise be retried forever.
pub fn deliveries(task_id: impl Display, attempt: u32) -> String {
    format!("task:{task_id}:{attempt}:deliveries")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys() {
        assert_eq!(run_cancelled("r1"), "run:r1:cancelled");
        assert_eq!(deliveries("t1", 2), "task:t1:2:deliveries");
    }
}
