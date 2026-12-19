//! Checks made before a task runs, against flags in Redis: has its run been
//! cancelled, and has this attempt already been delivered too many times?
//!
//! Both only save work. A cancelled run's results are ignored anyway (the
//! in-band marker decides), and an over-delivered task is retried by the
//! Orchestrator's lease sweeper. So if Redis is unavailable, every task
//! simply runs; the gate stays out of the way for a while before trying
//! Redis again, so an outage doesn't slow every task down.

use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use prill_common::flags;
use prill_proto::events::v1 as ev;
use redis::aio::ConnectionManager;
use tokio::sync::Mutex;

const REDIS_TIMEOUT: Duration = Duration::from_secs(1);
/// How long to leave Redis alone after it failed.
const BACKOFF: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Run,
    /// The run was cancelled: don't spend a model call on it.
    SkipCancelled,
    /// This attempt reached a worker more than `max_deliveries` times. Each
    /// earlier delivery must have died without a result (a crash, or a
    /// rebalance mid-task), so the message is probably what kills workers.
    SkipOverDelivered(u64),
}

pub struct Gate {
    client: Option<redis::Client>,
    conn: Mutex<Option<ConnectionManager>>,
    failed_at: StdMutex<Option<Instant>>,
    max_deliveries: u32,
}

impl Gate {
    pub fn new(redis_url: Option<&str>, max_deliveries: u32) -> anyhow::Result<Self> {
        Ok(Gate {
            client: redis_url.map(redis::Client::open).transpose()?,
            conn: Mutex::new(None),
            failed_at: StdMutex::new(None),
            max_deliveries,
        })
    }

    pub async fn check(&self, task: &ev::EvalTask) -> Decision {
        let Some(mut conn) = self.connection().await else { return Decision::Run };
        let cancelled = flags::run_cancelled(&task.run_id);
        let deliveries = flags::deliveries(&task.task_id, task.attempt);
        let mut pipe = redis::pipe();
        pipe.cmd("GET")
            .arg(&cancelled)
            .cmd("INCR")
            .arg(&deliveries)
            .cmd("EXPIRE")
            .arg(&deliveries)
            .arg(flags::TTL_SECS)
            .ignore();
        let reply =
            tokio::time::timeout(REDIS_TIMEOUT, pipe.query_async::<(Option<String>, u64)>(&mut conn)).await;
        match reply {
            Ok(Ok((Some(_), _))) => Decision::SkipCancelled,
            Ok(Ok((None, n))) if n > u64::from(self.max_deliveries) => Decision::SkipOverDelivered(n),
            Ok(Ok(_)) => Decision::Run,
            Ok(Err(e)) => {
                self.failed(&format!("redis error: {e}"));
                Decision::Run
            }
            Err(_) => {
                self.failed("redis timed out");
                Decision::Run
            }
        }
    }

    async fn connection(&self) -> Option<ConnectionManager> {
        let client = self.client.as_ref()?;
        if self.failed_at.lock().expect("gate lock").is_some_and(|t| t.elapsed() < BACKOFF) {
            return None;
        }
        let mut conn = self.conn.lock().await;
        if conn.is_none() {
            match tokio::time::timeout(REDIS_TIMEOUT * 2, client.get_connection_manager()).await {
                Ok(Ok(c)) => *conn = Some(c),
                Ok(Err(e)) => {
                    self.failed(&format!("redis unavailable: {e}"));
                    return None;
                }
                Err(_) => {
                    self.failed("redis connection timed out");
                    return None;
                }
            }
        }
        conn.clone()
    }

    fn failed(&self, why: &str) {
        let mut at = self.failed_at.lock().expect("gate lock");
        if at.is_none_or(|t| t.elapsed() >= BACKOFF) {
            tracing::warn!(why, "skipping cancel and redelivery checks for a while");
        }
        *at = Some(Instant::now());
    }
}
