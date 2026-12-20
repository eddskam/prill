//! Live progress: snapshots of a run's counters, published to Redis.
//!
//! Every message is a complete snapshot, never a delta. Redis pub/sub may
//! drop a message (a subscriber reconnecting, Redis restarting), and that's
//! harmless: the next snapshot carries everything the lost one did.
//!
//! Publishing is coalesced. The consumer marks a run "dirty" when something
//! changes, and the publisher sends one snapshot per dirty run every
//! `interval` (250 ms by default), so a run finishing 1,000 tasks a second
//! costs four messages a second, not 1,000. A run's final state is
//! published at once.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use prill_proto::results::v1 as pb;
use prost::Message as _;
use redis::aio::ConnectionManager;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::repo::{self, ModelRow, RunRow, Throughput};

/// The throughput window behind the ETA.
const WINDOW_SECS: f64 = 30.0;

/// Builds a run's current snapshot from the database.
pub async fn snapshot(pool: &PgPool, run: &RunRow) -> sqlx::Result<pb::RunProgress> {
    let models = repo::run_models(pool, run.id).await?;
    let throughput = repo::throughput(pool, run.id).await?;
    Ok(build(run, &models, &throughput, Utc::now()))
}

pub fn counts(total: i32, passed: i32, failed: i32, errored: i32) -> pb::Counts {
    let n = |v: i32| u32::try_from(v).unwrap_or(0);
    pb::Counts {
        total: n(total),
        done: n(passed + failed + errored),
        passed: n(passed),
        failed: n(failed),
        errored: n(errored),
    }
}

pub fn state(s: &str) -> pb::RunState {
    match s {
        "completed" => pb::RunState::Completed,
        "failed" => pb::RunState::Failed,
        "cancelled" => pb::RunState::Cancelled,
        _ => pb::RunState::Running,
    }
}

pub fn display_name(m: &ModelRow) -> String {
    m.display_name.clone().unwrap_or_else(|| m.provider_model_id.to_string())
}

pub fn model_progress(m: &ModelRow) -> pb::ModelProgress {
    pb::ModelProgress {
        provider_model_id: m.provider_model_id.to_string(),
        display_name: display_name(m),
        counts: Some(counts(m.total.max(m.passed + m.failed + m.errored), m.passed, m.failed, m.errored)),
    }
}

/// The snapshot itself; pure, so the arithmetic is unit-tested.
pub fn build(run: &RunRow, models: &[ModelRow], t: &Throughput, now: DateTime<Utc>) -> pb::RunProgress {
    let (passed, failed, errored) =
        models.iter().fold((0, 0, 0), |(p, f, e), m| (p + m.passed, f + m.failed, e + m.errored));
    // Until RunStarted arrives the run's total is unknown; what's done is
    // the best lower bound.
    let done = passed + failed + errored;
    let total = run.total_tasks.max(done);
    // RunFinished and the results travel on different topics, so this
    // service can hear that a run completed before it has read all of the
    // run's results (it may be catching up after a restart). The run shows
    // as completed only once every result is in; a failed run ends at once.
    //
    // Likewise a cancellation announced on `eval.runs` only shows once the
    // marker on `eval.results` has been read: results before it still count.
    let state = match state(&run.state) {
        pb::RunState::Completed if done < total => pb::RunState::Running,
        pb::RunState::Cancelled if !run.closed => pb::RunState::Running,
        s => s,
    };

    // While running: results per second over the last 30 s (or since the
    // first result, if the run is younger than that). Once over: the run's
    // average, first result to last, which stays put.
    let throughput = if state == pb::RunState::Running {
        let elapsed = t.first.map_or(0.0, |f| (now - f).num_milliseconds() as f64 / 1000.0);
        t.recent as f64 / elapsed.clamp(1.0, WINDOW_SECS)
    } else {
        let span = match (t.first, t.last) {
            (Some(f), Some(l)) => (l - f).num_milliseconds() as f64 / 1000.0,
            _ => 0.0,
        };
        f64::from(passed + failed + errored) / span.max(1.0)
    };
    let remaining = total - (passed + failed + errored);
    let eta_ms = (state == pb::RunState::Running && remaining > 0 && throughput > 0.0)
        .then(|| (f64::from(remaining) / throughput * 1000.0).round() as u64);

    pb::RunProgress {
        run_id: run.id.to_string(),
        state: state as i32,
        counts: Some(counts(total, passed, failed, errored)),
        models: models.iter().map(model_progress).collect(),
        throughput_per_sec: (throughput * 100.0).round() / 100.0,
        eta_ms,
        failure_reason: run.failure_reason.clone().unwrap_or_default(),
        updated_at_ms: now.timestamp_millis(),
    }
}

/// Runs whose snapshot is out of date.
#[derive(Default)]
pub struct Dirty {
    runs: Mutex<HashSet<Uuid>>,
    urgent: Notify,
}

impl Dirty {
    pub fn mark(&self, run_id: Uuid) {
        self.runs.lock().expect("dirty set poisoned").insert(run_id);
    }

    /// Marks a run and publishes without waiting for the next tick.
    pub fn mark_urgent(&self, run_id: Uuid) {
        self.mark(run_id);
        self.urgent.notify_one();
    }

    fn take(&self) -> Vec<Uuid> {
        self.runs.lock().expect("dirty set poisoned").drain().collect()
    }
}

pub struct Publisher {
    pub pool: PgPool,
    pub redis: redis::Client,
    pub dirty: Arc<Dirty>,
    pub interval: Duration,
}

impl Publisher {
    pub async fn run(self, shutdown: CancellationToken) {
        let mut conn: Option<ConnectionManager> = None;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = tokio::time::sleep(self.interval) => {}
                () = self.dirty.urgent.notified() => {}
            }
            self.flush(&mut conn).await;
        }
        // One last flush, so a run that just finished isn't left showing
        // its previous state.
        self.flush(&mut conn).await;
    }

    async fn flush(&self, conn: &mut Option<ConnectionManager>) {
        let runs = self.dirty.take();
        if runs.is_empty() {
            return;
        }
        if conn.is_none() {
            match tokio::time::timeout(Duration::from_secs(2), self.redis.get_connection_manager()).await {
                Ok(Ok(c)) => *conn = Some(c),
                Ok(Err(e)) => tracing::warn!(error = %e, "redis unavailable; progress updates paused"),
                Err(_) => tracing::warn!("redis connection timed out; progress updates paused"),
            }
        }
        let Some(c) = conn.as_mut() else {
            // Keep them dirty; they go out once Redis is back.
            runs.into_iter().for_each(|r| self.dirty.mark(r));
            return;
        };
        for run_id in runs {
            if let Err(e) = self.publish(c, run_id).await {
                tracing::warn!(%run_id, error = %e, "could not publish progress; will retry");
                self.dirty.mark(run_id);
            }
        }
    }

    async fn publish(&self, conn: &mut ConnectionManager, run_id: Uuid) -> anyhow::Result<()> {
        let Some(run) = repo::get_run(&self.pool, run_id, None).await? else {
            return Ok(());
        };
        let snapshot = snapshot(&self.pool, &run).await?;
        redis::cmd("PUBLISH")
            .arg(prill_common::progress::channel(run_id))
            .arg(snapshot.encode_to_vec())
            .query_async::<i64>(conn)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(total: i32, state: &str) -> RunRow {
        RunRow {
            id: Uuid::nil(),
            owner_id: None,
            total_tasks: total,
            state: state.into(),
            closed: state == "cancelled",
            failure_reason: None,
            updated_at: Utc::now(),
        }
    }

    fn model(total: i32, passed: i32, failed: i32, errored: i32) -> ModelRow {
        ModelRow {
            provider_model_id: Uuid::now_v7(),
            provider: Some("mock".into()),
            model_name: Some("m".into()),
            display_name: Some("M".into()),
            price_in_micros_per_mtok: 0,
            price_out_micros_per_mtok: 0,
            total,
            passed,
            failed,
            errored,
            score_sum: f64::from(passed),
            input_tokens: 0,
            output_tokens: 0,
            judge_input_tokens: 0,
            judge_output_tokens: 0,
        }
    }

    #[test]
    fn sums_models_and_estimates_time_left() {
        let now = Utc::now();
        // 60 done in the last 30 s of a 2-minute-old run: 2 per second.
        let t = Throughput { recent: 60, first: Some(now - chrono::Duration::seconds(120)), last: None };
        let p = build(&run(200, "running"), &[model(100, 50, 10, 0), model(100, 30, 5, 5)], &t, now);
        let c = p.counts.unwrap();
        assert_eq!((c.total, c.done, c.passed, c.failed, c.errored), (200, 100, 80, 15, 5));
        assert_eq!(p.throughput_per_sec, 2.0);
        assert_eq!(p.eta_ms, Some(50_000), "100 left at 2/s");
        assert_eq!(p.models.len(), 2);
        assert_eq!(p.models[1].counts.unwrap().done, 40);
    }

    #[test]
    fn young_runs_use_their_age_as_the_window() {
        let now = Utc::now();
        let t = Throughput { recent: 10, first: Some(now - chrono::Duration::seconds(5)), last: None };
        let p = build(&run(100, "running"), &[model(100, 10, 0, 0)], &t, now);
        assert_eq!(p.throughput_per_sec, 2.0);
        assert_eq!(p.eta_ms, Some(45_000));
    }

    #[test]
    fn completed_only_once_every_result_is_in() {
        // RunFinished arrived ahead of most results.
        let now = Utc::now();
        let t = Throughput { recent: 12, first: Some(now - chrono::Duration::seconds(2)), last: None };
        let catching_up = build(&run(200, "completed"), &[model(200, 9, 3, 0)], &t, now);
        assert_eq!(catching_up.state, pb::RunState::Running as i32);
        assert!(catching_up.eta_ms.is_some());
        let caught_up = build(&run(200, "completed"), &[model(200, 150, 40, 10)], &t, now);
        assert_eq!(caught_up.state, pb::RunState::Completed as i32);
        // A failed run ends at once, whatever is still outstanding.
        let failed = build(&run(200, "failed"), &[model(200, 9, 3, 0)], &t, now);
        assert_eq!(failed.state, pb::RunState::Failed as i32);
    }

    #[test]
    fn cancelled_only_once_the_marker_is_read() {
        let now = Utc::now();
        let t = Throughput { recent: 3, first: Some(now), last: None };
        // RunFinished(cancelled) came in on eval.runs; the marker on
        // eval.results hasn't been reached yet.
        let announced = RunRow { closed: false, ..run(10, "cancelled") };
        let p = build(&announced, &[model(10, 3, 0, 0)], &t, now);
        assert_eq!(p.state, pb::RunState::Running as i32);
        let closed = build(&run(10, "cancelled"), &[model(10, 3, 0, 0)], &t, now);
        assert_eq!(closed.state, pb::RunState::Cancelled as i32);
        assert_eq!(closed.eta_ms, None);
        assert_eq!(closed.counts.unwrap().done, 3, "7 of 10 never ran");
    }

    #[test]
    fn no_eta_when_idle_or_finished() {
        let now = Utc::now();
        let idle = Throughput { recent: 0, first: Some(now - chrono::Duration::minutes(5)), last: None };
        assert_eq!(build(&run(10, "running"), &[model(10, 3, 0, 0)], &idle, now).eta_ms, None);
        let busy = Throughput { recent: 10, first: Some(now), last: None };
        let done = build(&run(10, "completed"), &[model(10, 10, 0, 0)], &busy, now);
        assert_eq!(done.eta_ms, None);
        assert_eq!(done.state, pb::RunState::Completed as i32);
    }

    #[test]
    fn a_finished_run_reports_its_average_rate() {
        let now = Utc::now();
        // 10 results over 4 s, finished long ago: nothing recent.
        let t = Throughput {
            recent: 0,
            first: Some(now - chrono::Duration::seconds(64)),
            last: Some(now - chrono::Duration::seconds(60)),
        };
        let p = build(&run(10, "completed"), &[model(10, 10, 0, 0)], &t, now);
        assert_eq!(p.throughput_per_sec, 2.5);
    }

    #[test]
    fn unknown_totals_never_go_below_done() {
        // Results arrived before RunStarted: totals are still 0.
        let now = Utc::now();
        let t = Throughput { recent: 3, first: Some(now), last: None };
        let p = build(&run(0, "running"), &[model(0, 2, 1, 0)], &t, now);
        assert_eq!(p.counts.unwrap().total, 3);
        assert_eq!(p.models[0].counts.unwrap().total, 3);
        assert_eq!(p.eta_ms, None, "nothing known to be left");
    }
}
