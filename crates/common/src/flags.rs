//! Redis keys shared by the services that write them (Orchestrator,
//! Catalog) and the Workers that read them.
//!
//! The cancel and delivery flags only save work: correctness never depends
//! on them, so both sides carry on when Redis is unavailable. The rate-limit
//! keys are different: they're how Workers share a provider's limits, so a
//! Worker configured with Redis waits for it rather than call unlimited.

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

/// A provider model's current limits, `"<rpm> <tpm>"`, written by the
/// Catalog (on every change, and a full resync at startup and every minute)
/// and read by Workers inside the rate-limit script. No TTL.
pub fn model_limits(provider_model_id: impl Display) -> String {
    format!("model:{provider_model_id}:limits")
}

/// The request and token buckets of a provider model, shared by every
/// Worker (a hash: `tokens`, `at_ms`).
pub fn rate_bucket(provider_model_id: impl Display, which: Bucket) -> String {
    let which = match which {
        Bucket::Requests => "req",
        Bucket::Tokens => "tok",
    };
    format!("ratelimit:{provider_model_id}:{which}")
}

/// Set (with a TTL) when the provider answered 429: every Worker waits
/// until it expires before calling that model again.
pub fn rate_paused(provider_model_id: impl Display) -> String {
    format!("ratelimit:{provider_model_id}:paused")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bucket {
    Requests,
    Tokens,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys() {
        assert_eq!(run_cancelled("r1"), "run:r1:cancelled");
        assert_eq!(deliveries("t1", 2), "task:t1:2:deliveries");
        assert_eq!(model_limits("m1"), "model:m1:limits");
        assert_eq!(rate_bucket("m1", Bucket::Requests), "ratelimit:m1:req");
        assert_eq!(rate_bucket("m1", Bucket::Tokens), "ratelimit:m1:tok");
        assert_eq!(rate_paused("m1"), "ratelimit:m1:paused");
    }
}
