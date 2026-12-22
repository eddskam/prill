//! Database access. Every query is checked against the schema at compile
//! time (`sqlx::query!`); the metadata lives in `.sqlx/`.

use chrono::{DateTime, Utc};
use sqlx::{PgExecutor, PgPool, Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RunRow {
    pub id: Uuid,
    pub owner_id: Uuid,
    pub owner_role: String,
    pub eval_id: Uuid,
    pub eval_name: String,
    pub eval_version: i32,
    pub eval_version_id: Uuid,
    pub dataset_version_id: Uuid,
    pub dataset_name: String,
    pub prompt_template: String,
    pub scorer_type: String,
    pub scorer_config: serde_json::Value,
    pub max_output_tokens: i32,
    pub status: String,
    pub sample_count: i32,
    pub model_count: i32,
    pub total_tasks: i32,
    pub expanded_samples: i32,
    pub expansion_cursor: Option<String>,
    pub succeeded: i32,
    pub failed: i32,
    pub failure_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub cancelled: i32,
    pub retry_of: Option<Uuid>,
    /// A [`JudgeModel`], for llm_judge runs.
    pub judge: Option<serde_json::Value>,
    /// The `traceparent` of the request that created the run, if traced.
    pub trace_parent: Option<String>,
    /// Set on guests' runs: when they are to be deleted.
    pub expires_at: Option<DateTime<Utc>>,
}

/// The judge of an llm_judge run, as the Catalog had it at creation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JudgeModel {
    pub provider_model_id: Uuid,
    pub provider: String,
    pub model_name: String,
    pub display_name: String,
    pub rpm_limit: i32,
    pub tpm_limit: i32,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
}

impl JudgeModel {
    pub fn from_row(run: &RunRow) -> Option<JudgeModel> {
        run.judge.as_ref().and_then(|j| serde_json::from_value(j.clone()).ok())
    }
}

#[derive(Debug, Clone)]
pub struct RunModelRow {
    pub provider_model_id: Uuid,
    pub provider: String,
    pub model_name: String,
    pub display_name: String,
    pub succeeded: i32,
    pub failed: i32,
    /// Set on re-runs, where models can have different task counts.
    pub total: Option<i32>,
}

pub struct NewRun<'a> {
    pub id: Uuid,
    pub owner_id: Uuid,
    pub owner_role: &'a str,
    pub eval_id: Uuid,
    pub eval_name: &'a str,
    pub eval_version: i32,
    pub eval_version_id: Uuid,
    pub dataset_version_id: Uuid,
    pub dataset_name: &'a str,
    pub prompt_template: &'a str,
    pub scorer_type: &'a str,
    pub scorer_config: &'a serde_json::Value,
    pub max_output_tokens: i32,
    pub sample_count: i32,
    pub judge: Option<&'a serde_json::Value>,
    pub trace_parent: Option<&'a str>,
    pub expires_at: Option<DateTime<Utc>>,
}

pub struct NewRunModel {
    pub provider_model_id: Uuid,
    pub provider: &'static str,
    pub model_name: String,
    pub display_name: String,
    pub rpm_limit: i32,
    pub tpm_limit: i32,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
}

impl NewRunModel {
    pub fn into_judge(self) -> JudgeModel {
        JudgeModel {
            provider_model_id: self.provider_model_id,
            provider: self.provider.to_owned(),
            model_name: self.model_name,
            display_name: self.display_name,
            rpm_limit: self.rpm_limit,
            tpm_limit: self.tpm_limit,
            price_in_micros_per_mtok: self.price_in_micros_per_mtok,
            price_out_micros_per_mtok: self.price_out_micros_per_mtok,
        }
    }
}

/// Records a run and its models, and queues its `started` event; the
/// background expander does the rest.
pub async fn insert_run(pool: &PgPool, run: &NewRun<'_>, models: &[NewRunModel]) -> sqlx::Result<RunRow> {
    let model_count = i32::try_from(models.len()).expect("model count is capped by validation");
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as!(
        RunRow,
        r#"INSERT INTO runs (id, owner_id, owner_role, eval_id, eval_name, eval_version, eval_version_id,
                             dataset_version_id, dataset_name, prompt_template, scorer_type, scorer_config,
                             max_output_tokens, sample_count, model_count, total_tasks, judge, trace_parent,
                             expires_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $14::int4 * $15::int4, $16, $17,
                   $18)
           RETURNING *"#,
        run.id,
        run.owner_id,
        run.owner_role,
        run.eval_id,
        run.eval_name,
        run.eval_version,
        run.eval_version_id,
        run.dataset_version_id,
        run.dataset_name,
        run.prompt_template,
        run.scorer_type,
        run.scorer_config,
        run.max_output_tokens,
        run.sample_count,
        model_count,
        run.judge,
        run.trace_parent,
        run.expires_at,
    )
    .fetch_one(&mut *tx)
    .await?;
    for (position, m) in models.iter().enumerate() {
        sqlx::query!(
            r#"INSERT INTO run_models (run_id, provider_model_id, position, provider, model_name, display_name,
                                      price_in_micros_per_mtok, price_out_micros_per_mtok, rpm_limit, tpm_limit)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"#,
            run.id,
            m.provider_model_id,
            position as i16,
            m.provider,
            m.model_name,
            m.display_name,
            m.price_in_micros_per_mtok,
            m.price_out_micros_per_mtok,
            m.rpm_limit,
            m.tpm_limit,
        )
        .execute(&mut *tx)
        .await?;
    }
    queue_run_event(&mut tx, run.id, "started").await?;
    tx.commit().await?;
    Ok(row)
}

/// `owner = None` means no owner restriction (admin access).
pub async fn get_run(db: impl PgExecutor<'_>, id: Uuid, owner: Option<Uuid>) -> sqlx::Result<Option<RunRow>> {
    sqlx::query_as!(
        RunRow,
        "SELECT * FROM runs WHERE id = $1 AND ($2::uuid IS NULL OR owner_id = $2)",
        id,
        owner
    )
    .fetch_optional(db)
    .await
}

pub async fn run_models(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<RunModelRow>> {
    sqlx::query_as!(
        RunModelRow,
        r#"SELECT provider_model_id, provider, model_name, display_name, succeeded, failed, total
           FROM run_models WHERE run_id = $1 ORDER BY position"#,
        run_id
    )
    .fetch_all(db)
    .await
}

/// Newest first, keyset-paginated on id (UUIDv7, so time-ordered). Without
/// an owner (an admin's list), guests' runs are left out: they would bury
/// everyone else's.
pub async fn list_runs(
    db: impl PgExecutor<'_>,
    owner: Option<Uuid>,
    eval_id: Option<Uuid>,
    before: Option<Uuid>,
    limit: i64,
) -> sqlx::Result<Vec<RunRow>> {
    sqlx::query_as!(
        RunRow,
        r#"SELECT * FROM runs
           WHERE (owner_id = $1 OR ($1::uuid IS NULL AND expires_at IS NULL))
             AND ($2::uuid IS NULL OR eval_id = $2)
             AND ($3::uuid IS NULL OR id < $3)
           ORDER BY id DESC LIMIT $4"#,
        owner,
        eval_id,
        before,
        limit
    )
    .fetch_all(db)
    .await
}

// ---------- expansion ----------

/// Picks the oldest run that still needs tasks (new, or interrupted mid-way)
/// and marks it as expanding. `SKIP LOCKED` lets several orchestrators claim
/// different runs without blocking each other.
pub async fn claim_run_to_expand(pool: &PgPool) -> sqlx::Result<Option<RunRow>> {
    sqlx::query_as!(
        RunRow,
        r#"UPDATE runs SET status = 'expanding', updated_at = now()
           WHERE id = (SELECT id FROM runs WHERE status IN ('pending', 'expanding')
                       ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
           RETURNING *"#
    )
    .fetch_optional(pool)
    .await
}

pub struct NewTask {
    pub id: Uuid,
    pub provider_model_id: Uuid,
    pub sample_id: Uuid,
    pub sample_ordinal: i32,
    pub prompt: String,
    pub expected: Option<String>,
}

/// Saves one page of tasks and the expansion progress atomically.
///
/// The progress update is conditional on `done_before`: if another process
/// advanced this run's expansion in the meantime, nothing is written and
/// `false` is returned. The unique key on (run, sample, model) is the final
/// guard against duplicates.
pub async fn append_expansion_page(
    pool: &PgPool,
    run_id: Uuid,
    done_before: i32,
    done_after: i32,
    next_cursor: Option<&str>,
    tasks: &[NewTask],
) -> sqlx::Result<bool> {
    let mut tx = pool.begin().await?;
    let advanced = sqlx::query!(
        r#"UPDATE runs SET expanded_samples = $3, expansion_cursor = $4, updated_at = now()
           WHERE id = $1 AND expanded_samples = $2 AND status = 'expanding'"#,
        run_id,
        done_before,
        done_after,
        next_cursor
    )
    .execute(&mut *tx)
    .await?
    .rows_affected()
        == 1;
    if !advanced {
        return Ok(false);
    }
    let ids: Vec<Uuid> = tasks.iter().map(|t| t.id).collect();
    let models: Vec<Uuid> = tasks.iter().map(|t| t.provider_model_id).collect();
    let samples: Vec<Uuid> = tasks.iter().map(|t| t.sample_id).collect();
    let ordinals: Vec<i32> = tasks.iter().map(|t| t.sample_ordinal).collect();
    let prompts: Vec<String> = tasks.iter().map(|t| t.prompt.clone()).collect();
    let expected: Vec<Option<String>> = tasks.iter().map(|t| t.expected.clone()).collect();
    sqlx::query!(
        r#"INSERT INTO tasks (id, run_id, provider_model_id, sample_id, sample_ordinal, prompt, expected)
           SELECT u.id, $2, u.model, u.sample, u.ordinal, u.prompt, u.expected
           FROM UNNEST($1::uuid[], $3::uuid[], $4::uuid[], $5::int4[], $6::text[], $7::text[])
                AS u(id, model, sample, ordinal, prompt, expected)
           ON CONFLICT (run_id, sample_id, provider_model_id) DO NOTHING"#,
        &ids,
        run_id,
        &models,
        &samples,
        &ordinals,
        &prompts,
        &expected as &[Option<String>],
    )
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Every task exists: the run is now running, or already completed if every
/// result arrived while it was still expanding.
pub async fn finish_expansion(pool: &PgPool, run_id: Uuid) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    let status = sqlx::query_scalar!(
        r#"UPDATE runs SET
             total_tasks = expanded_samples * model_count,
             status = CASE WHEN succeeded + failed >= expanded_samples * model_count
                           THEN 'completed' ELSE 'running' END,
             started_at = now(),
             finished_at = CASE WHEN succeeded + failed >= expanded_samples * model_count
                                THEN now() END,
             updated_at = now()
           WHERE id = $1 AND status = 'expanding'
           RETURNING status"#,
        run_id
    )
    .fetch_optional(&mut *tx)
    .await?;
    if status.as_deref() == Some("completed") {
        queue_run_event(&mut tx, run_id, "finished").await?;
    }
    tx.commit().await
}

pub async fn fail_run(pool: &PgPool, run_id: Uuid, reason: &str) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    let failed = sqlx::query!(
        r#"UPDATE runs SET status = 'failed', failure_reason = $2, finished_at = now(), updated_at = now()
           WHERE id = $1 AND status IN ('pending', 'expanding', 'running')"#,
        run_id,
        reason
    )
    .execute(&mut *tx)
    .await?
    .rows_affected()
        == 1;
    if failed {
        queue_run_event(&mut tx, run_id, "finished").await?;
    }
    tx.commit().await
}

// ---------- outbox relay ----------

#[derive(Debug)]
pub struct OutboxRow {
    pub id: Uuid,
    pub run_id: Uuid,
    pub attempt: i32,
    pub sample_id: Uuid,
    pub sample_ordinal: i32,
    pub prompt: String,
    pub expected: Option<String>,
    pub created_at: DateTime<Utc>,
    pub provider_model_id: Uuid,
    pub provider: String,
    pub model_name: String,
    pub rpm_limit: i32,
    pub tpm_limit: i32,
    pub scorer_type: String,
    pub scorer_config: serde_json::Value,
    pub judge: Option<serde_json::Value>,
    pub max_output_tokens: i32,
    /// Set when the sweeper gave up on the task: it goes to the dead-letter
    /// topic instead of to the workers.
    pub dead_letter_reason: Option<String>,
    /// The run's trace (see [`RunRow::trace_parent`]) and its model count,
    /// which together decide whether the task joins that trace.
    pub trace_parent: Option<String>,
    pub model_count: i32,
}

/// Locks pending tasks for publishing, fairly: each active run may have at
/// most `window` tasks queued (sent but unfinished), and the batch takes
/// runs' oldest pending tasks in turn: every run's first, then every run's
/// second, and so on. A 100,000-task run can't fill Kafka ahead of a
/// 50-task run started after it: the small one waits for at most one
/// window per run, not for the whole big run.
///
/// Dead letters skip the window: they go to the dead-letter topic, not to
/// workers. `SKIP LOCKED` means a second relay takes the next batch instead
/// of waiting or double-publishing.
pub async fn claim_pending_tasks(
    tx: &mut Transaction<'_, Postgres>,
    limit: i64,
    window: i64,
) -> sqlx::Result<Vec<OutboxRow>> {
    sqlx::query_as!(
        OutboxRow,
        r#"WITH active AS (
               SELECT r.id,
                      (SELECT count(*) FROM tasks q WHERE q.run_id = r.id AND q.status = 'queued') AS queued
               FROM runs r
               -- A cancelled run's tasks are never sent; the cancellation
               -- marks them cancelled.
               WHERE r.status IN ('expanding', 'running')
           ),
           picked AS (
               SELECT p.id, row_number() OVER (PARTITION BY p.run_id ORDER BY p.id) AS turn
               FROM active a
               CROSS JOIN LATERAL (
                   SELECT t.id, t.run_id FROM tasks t
                   WHERE t.run_id = a.id AND t.status = 'pending' AND t.dead_letter_reason IS NULL
                   ORDER BY t.id
                   LIMIT GREATEST($2 - a.queued, 0)
               ) p
               UNION ALL
               SELECT t.id, 0 FROM tasks t JOIN active a ON a.id = t.run_id
               WHERE t.status = 'pending' AND t.dead_letter_reason IS NOT NULL
           ),
           batch AS (SELECT id FROM picked ORDER BY turn, id LIMIT $1)
           SELECT t.id, t.run_id, t.attempt, t.sample_id, t.sample_ordinal, t.prompt, t.expected, t.created_at,
                  t.provider_model_id, m.provider, m.model_name, m.rpm_limit, m.tpm_limit,
                  r.scorer_type, r.scorer_config, r.judge, r.max_output_tokens, t.dead_letter_reason,
                  r.trace_parent, r.model_count
           FROM tasks t
           JOIN runs r ON r.id = t.run_id
           JOIN run_models m ON m.run_id = t.run_id AND m.provider_model_id = t.provider_model_id
           WHERE t.id IN (SELECT id FROM batch) AND t.status = 'pending'
           ORDER BY t.id
           FOR UPDATE OF t SKIP LOCKED"#,
        limit,
        window
    )
    .fetch_all(&mut **tx)
    .await
}

/// How much work is waiting, for metrics.
pub struct Backlog {
    pub pending: i64,
    pub queued: i64,
    pub active_runs: i64,
}

pub async fn backlog(db: impl PgExecutor<'_>) -> sqlx::Result<Backlog> {
    sqlx::query_as!(
        Backlog,
        r#"SELECT (SELECT count(*) FROM tasks WHERE status = 'pending') AS "pending!",
                  (SELECT count(*) FROM tasks WHERE status = 'queued') AS "queued!",
                  (SELECT count(*) FROM runs WHERE status IN ('pending', 'expanding', 'running')) AS "active_runs!""#
    )
    .fetch_one(db)
    .await
}

pub async fn mark_queued(tx: &mut Transaction<'_, Postgres>, ids: &[Uuid]) -> sqlx::Result<()> {
    sqlx::query!(
        "UPDATE tasks SET status = 'queued', queued_at = now() WHERE id = ANY($1) AND status = 'pending'",
        ids
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

// ---------- results ----------

/// `error_kind` of the stand-in result for a dead-lettered task.
pub const DEAD_LETTERED: &str = "dead_lettered";

pub struct TaskOutcome<'a> {
    pub task_id: Uuid,
    pub succeeded: bool,
    pub error_kind: Option<&'a str>,
    pub error_message: Option<&'a str>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Recorded {
    /// The task finished; `run_completed` is set when it was the run's last.
    Applied { run_completed: bool },
    /// The task had already finished: a redelivered result. Nothing changed.
    Duplicate,
}

/// Records a task's outcome and bumps the run's counters, once. A second
/// result for the same task (Kafka redelivery) changes nothing.
pub async fn record_outcome(pool: &PgPool, o: &TaskOutcome<'_>) -> sqlx::Result<Recorded> {
    let mut recorded = record_outcomes(pool, std::slice::from_ref(o)).await?;
    Ok(recorded.pop().unwrap_or(Recorded::Duplicate))
}

/// Records a batch of outcomes in one transaction, with one counter update
/// per run and model instead of one per task. Returns one entry per input,
/// in order; a task that already finished, or that appears earlier in the
/// batch, is a `Duplicate` (the first outcome wins). Rows are locked in id
/// order, so two writers can't deadlock.
pub async fn record_outcomes(pool: &PgPool, outcomes: &[TaskOutcome<'_>]) -> sqlx::Result<Vec<Recorded>> {
    use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

    let mut out: Vec<Recorded> = outcomes.iter().map(|_| Recorded::Duplicate).collect();
    let mut seen = HashSet::new();
    let first: Vec<usize> = (0..outcomes.len()).filter(|&i| seen.insert(outcomes[i].task_id)).collect();
    if first.is_empty() {
        return Ok(out);
    }
    let status = |o: &TaskOutcome<'_>| match (o.succeeded, o.error_kind) {
        (true, _) => "succeeded",
        // The Orchestrator's own stand-in result for a task it gave up on.
        (false, Some(DEAD_LETTERED)) => "dead",
        (false, _) => "failed",
    };
    let ids: Vec<Uuid> = first.iter().map(|&i| outcomes[i].task_id).collect();

    let mut tx = pool.begin().await?;
    sqlx::query!("SELECT id FROM tasks WHERE id = ANY($1) ORDER BY id FOR UPDATE", &ids)
        .fetch_all(&mut *tx)
        .await?;
    let finished: HashMap<Uuid, (Uuid, Uuid)> = sqlx::query!(
        r#"UPDATE tasks AS t SET status = o.status, error_kind = o.error_kind, error_message = o.error_message,
                                 finished_at = now()
           FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[]) AS o(id, status, error_kind, error_message)
           WHERE t.id = o.id AND t.status IN ('pending', 'queued')
           RETURNING t.id, t.run_id, t.provider_model_id"#,
        &ids,
        &first.iter().map(|&i| status(&outcomes[i]).to_owned()).collect::<Vec<_>>(),
        &first.iter().map(|&i| outcomes[i].error_kind.map(str::to_owned)).collect::<Vec<_>>() as &[Option<String>],
        &first.iter().map(|&i| outcomes[i].error_message.map(str::to_owned)).collect::<Vec<_>>()
            as &[Option<String>],
    )
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .map(|t| (t.id, (t.run_id, t.provider_model_id)))
    .collect();
    if finished.is_empty() {
        tx.commit().await?;
        return Ok(out);
    }

    // (succeeded, failed) per run and model, then per run.
    let mut per_model: BTreeMap<(Uuid, Uuid), (i32, i32)> = BTreeMap::new();
    for &i in &first {
        let o = &outcomes[i];
        if let Some(key) = finished.get(&o.task_id) {
            let d = per_model.entry(*key).or_default();
            if o.succeeded { d.0 += 1 } else { d.1 += 1 }
        }
    }
    let mut per_run: BTreeMap<Uuid, (i32, i32)> = BTreeMap::new();
    for ((run, _), (ok, bad)) in &per_model {
        let d = per_run.entry(*run).or_default();
        d.0 += ok;
        d.1 += bad;
    }
    sqlx::query!(
        r#"UPDATE run_models AS m SET succeeded = m.succeeded + d.ok, failed = m.failed + d.bad
           FROM unnest($1::uuid[], $2::uuid[], $3::int4[], $4::int4[]) AS d(run_id, provider_model_id, ok, bad)
           WHERE m.run_id = d.run_id AND m.provider_model_id = d.provider_model_id"#,
        &per_model.keys().map(|k| k.0).collect::<Vec<_>>(),
        &per_model.keys().map(|k| k.1).collect::<Vec<_>>(),
        &per_model.values().map(|d| d.0).collect::<Vec<_>>(),
        &per_model.values().map(|d| d.1).collect::<Vec<_>>(),
    )
    .execute(&mut *tx)
    .await?;
    let run_ids: Vec<Uuid> = per_run.keys().copied().collect();
    sqlx::query!("SELECT id FROM runs WHERE id = ANY($1) ORDER BY id FOR UPDATE", &run_ids)
        .fetch_all(&mut *tx)
        .await?;
    // Only a fully expanded ('running') run can complete here; a run still
    // expanding completes in finish_expansion. Only the batch holding a
    // run's last result moves it to completed, so this happens once per run.
    let completed: BTreeSet<Uuid> = sqlx::query!(
        r#"UPDATE runs AS r SET
             succeeded = r.succeeded + d.ok,
             failed = r.failed + d.bad,
             status = CASE WHEN r.status = 'running' AND r.succeeded + r.failed + d.ok + d.bad >= r.total_tasks
                           THEN 'completed' ELSE r.status END,
             finished_at = CASE WHEN r.status = 'running' AND r.succeeded + r.failed + d.ok + d.bad >= r.total_tasks
                                THEN now() ELSE r.finished_at END,
             updated_at = now()
           FROM unnest($1::uuid[], $2::int4[], $3::int4[]) AS d(id, ok, bad)
           WHERE r.id = d.id
           RETURNING r.id, r.status"#,
        &run_ids,
        &per_run.values().map(|d| d.0).collect::<Vec<_>>(),
        &per_run.values().map(|d| d.1).collect::<Vec<_>>(),
    )
    .fetch_all(&mut *tx)
    .await?
    .into_iter()
    .filter(|r| r.status == "completed")
    .map(|r| r.id)
    .collect();
    for run_id in &completed {
        queue_run_event(&mut tx, *run_id, "finished").await?;
    }
    tx.commit().await?;

    // The run's last task is the one that completed it; mark it once.
    let mut marked = HashSet::new();
    for &i in first.iter().rev() {
        if let Some((run, _)) = finished.get(&outcomes[i].task_id) {
            let run_completed = completed.contains(run) && marked.insert(*run);
            out[i] = Recorded::Applied { run_completed };
        }
    }
    Ok(out)
}

/// Whether a task id exists at all (to tell redeliveries from strays).
pub async fn task_exists(pool: &PgPool, id: Uuid) -> sqlx::Result<bool> {
    sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM tasks WHERE id = $1) AS "exists!""#, id)
        .fetch_one(pool)
        .await
}

// ---------- run events outbox ----------

async fn queue_run_event(tx: &mut Transaction<'_, Postgres>, run_id: Uuid, kind: &str) -> sqlx::Result<()> {
    sqlx::query!("INSERT INTO run_events (run_id, kind) VALUES ($1, $2)", run_id, kind)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[derive(Debug)]
pub struct RunEventRow {
    pub id: i64,
    pub run_id: Uuid,
    pub kind: String,
    pub created_at: DateTime<Utc>,
}

/// Locks the oldest unpublished run events, like [`claim_pending_tasks`].
pub async fn claim_run_events(
    tx: &mut Transaction<'_, Postgres>,
    limit: i64,
) -> sqlx::Result<Vec<RunEventRow>> {
    sqlx::query_as!(
        RunEventRow,
        r#"SELECT id, run_id, kind, created_at FROM run_events
           WHERE published_at IS NULL
           ORDER BY id
           LIMIT $1
           FOR UPDATE SKIP LOCKED"#,
        limit
    )
    .fetch_all(&mut **tx)
    .await
}

pub async fn mark_run_events_published(tx: &mut Transaction<'_, Postgres>, ids: &[i64]) -> sqlx::Result<()> {
    sqlx::query!("UPDATE run_events SET published_at = now() WHERE id = ANY($1)", ids)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct RunModelInfoRow {
    pub provider_model_id: Uuid,
    pub provider: String,
    pub model_name: String,
    pub display_name: String,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
    pub total: Option<i32>,
}

pub async fn run_model_info(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<RunModelInfoRow>> {
    sqlx::query_as!(
        RunModelInfoRow,
        r#"SELECT provider_model_id, provider, model_name, display_name,
                  price_in_micros_per_mtok, price_out_micros_per_mtok, total
           FROM run_models WHERE run_id = $1 ORDER BY position"#,
        run_id
    )
    .fetch_all(db)
    .await
}

// ---------- leases ----------

/// Records a worker's claim on a task. A `started` claim takes the lease
/// (from whoever held it: Kafka may have redelivered the task to another
/// worker); a heartbeat only renews the holder's own lease. Claims for an
/// earlier attempt, or for a task that already has a result, change
/// nothing. Returns whether the lease changed.
pub async fn record_claim(
    pool: &PgPool,
    task_id: Uuid,
    attempt: i32,
    worker_id: &str,
    started: bool,
    lease: std::time::Duration,
) -> sqlx::Result<bool> {
    let lease_ms = i64::try_from(lease.as_millis()).unwrap_or(i64::MAX);
    let updated = sqlx::query!(
        r#"UPDATE tasks SET lease_owner = $3,
                            lease_expires_at = now() + make_interval(secs => $5::float8 / 1000)
           WHERE id = $1 AND attempt = $2 AND status = 'queued'
             AND ($4 OR lease_owner = $3)"#,
        task_id,
        attempt,
        worker_id,
        started,
        lease_ms as f64,
    )
    .execute(pool)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

#[derive(Debug, Clone)]
pub struct SweptTask {
    pub id: Uuid,
    pub run_id: Uuid,
    /// The attempt that will be published next (unchanged if dead-lettered).
    pub attempt: i32,
    pub dead_lettered: bool,
}

/// Takes back tasks whose lease ran out without a result: each goes back to
/// 'pending' for the relay, as the next attempt, or, after `max_attempts`,
/// marked for the dead-letter topic. `SKIP LOCKED` lets several
/// Orchestrators sweep at once without taking the same task twice.
///
/// A result from the earlier attempt can still arrive afterwards and is
/// accepted as usual: the first result for a task wins, whichever attempt
/// produced it.
pub async fn sweep_expired_leases(
    pool: &PgPool,
    max_attempts: i32,
    limit: i64,
) -> sqlx::Result<Vec<SweptTask>> {
    sqlx::query_as!(
        SweptTask,
        r#"WITH expired AS (
             SELECT id FROM tasks
             WHERE status = 'queued' AND lease_expires_at < now()
             ORDER BY lease_expires_at
             LIMIT $2
             FOR UPDATE SKIP LOCKED
           )
           UPDATE tasks t SET
             status = 'pending',
             attempt = CASE WHEN t.attempt < $1 THEN t.attempt + 1 ELSE t.attempt END,
             dead_letter_reason = CASE WHEN t.attempt >= $1
               THEN format('no result after %s attempts; the last lease, held by %s, expired',
                           t.attempt, coalesce(t.lease_owner, 'unknown'))
               END,
             lease_owner = NULL,
             lease_expires_at = NULL,
             queued_at = NULL
           FROM expired WHERE t.id = expired.id
           RETURNING t.id, t.run_id, t.attempt, t.dead_letter_reason IS NOT NULL AS "dead_lettered!""#,
        max_attempts,
        limit
    )
    .fetch_all(pool)
    .await
}

// ---------- cancellation ----------

#[derive(Debug)]
pub enum CancelRequest {
    /// The run is now 'cancelling' and its cancel event is queued.
    Requested(RunRow),
    /// Already cancelling or cancelled: nothing to do.
    AlreadyCancelled(RunRow),
    /// Completed or failed: too late to cancel.
    Finished(RunRow),
    NotFound,
}

/// Marks a run as cancelling and queues its `cancel` event, which the relay
/// sends in-band on `eval.results`. The run only becomes 'cancelled' when
/// the results consumer reaches that marker ([`apply_cancel`]).
pub async fn request_cancel(pool: &PgPool, run_id: Uuid, owner: Option<Uuid>) -> sqlx::Result<CancelRequest> {
    let mut tx = pool.begin().await?;
    let Some(run) = sqlx::query_as!(
        RunRow,
        "SELECT * FROM runs WHERE id = $1 AND ($2::uuid IS NULL OR owner_id = $2) FOR UPDATE",
        run_id,
        owner
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(CancelRequest::NotFound);
    };
    match run.status.as_str() {
        "cancelling" | "cancelled" => return Ok(CancelRequest::AlreadyCancelled(run)),
        "completed" | "failed" => return Ok(CancelRequest::Finished(run)),
        _ => {}
    }
    let run = sqlx::query_as!(
        RunRow,
        "UPDATE runs SET status = 'cancelling', updated_at = now() WHERE id = $1 RETURNING *",
        run_id
    )
    .fetch_one(&mut *tx)
    .await?;
    queue_run_event(&mut tx, run_id, "cancel").await?;
    tx.commit().await?;
    Ok(CancelRequest::Requested(run))
}

/// Applies a run's cancellation marker, read from `eval.results` right
/// after the last result that counts: tasks without a result become
/// cancelled, and the run is finished. Returns the number cancelled, or
/// `None` if the marker was already applied (a replay).
pub async fn apply_cancel(pool: &PgPool, run_id: Uuid) -> sqlx::Result<Option<i32>> {
    let mut tx = pool.begin().await?;
    let Some(run) = sqlx::query!(
        "SELECT total_tasks, succeeded, failed FROM runs WHERE id = $1 AND status = 'cancelling' FOR UPDATE",
        run_id
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(None);
    };
    sqlx::query!(
        r#"UPDATE tasks SET status = 'cancelled', finished_at = now(), lease_owner = NULL, lease_expires_at = NULL
           WHERE run_id = $1 AND status IN ('pending', 'queued')"#,
        run_id
    )
    .execute(&mut *tx)
    .await?;
    // Tasks a cancelled expansion never created count as cancelled too, so
    // succeeded + failed + cancelled = total_tasks always holds.
    let cancelled = (run.total_tasks - run.succeeded - run.failed).max(0);
    sqlx::query!(
        r#"UPDATE runs SET status = 'cancelled', cancelled = $2, finished_at = now(), updated_at = now()
           WHERE id = $1"#,
        run_id,
        cancelled
    )
    .execute(&mut *tx)
    .await?;
    queue_run_event(&mut tx, run_id, "finished").await?;
    tx.commit().await?;
    Ok(Some(cancelled))
}

// ---------- re-runs ----------

#[derive(Debug, Clone)]
pub struct ErroredTask {
    pub provider_model_id: Uuid,
    pub sample_id: Uuid,
    pub sample_ordinal: i32,
    pub prompt: String,
    pub expected: Option<String>,
}

/// Tasks that got no answer: failed (provider errors, timeouts, scorer
/// errors) or dead-lettered. In dataset order.
pub async fn errored_tasks(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<ErroredTask>> {
    sqlx::query_as!(
        ErroredTask,
        r#"SELECT provider_model_id, sample_id, sample_ordinal, prompt, expected FROM tasks
           WHERE run_id = $1 AND status IN ('failed', 'dead')
           ORDER BY sample_ordinal, provider_model_id"#,
        run_id
    )
    .fetch_all(db)
    .await
}

/// Creates a re-run of `original`'s errored tasks: a new run with the same
/// pinned template, scorer, token limit and prices, and one task per
/// errored (sample, model). Its tasks are written at once (as 'pending',
/// for the relay), so there is nothing to expand.
pub async fn insert_rerun(
    pool: &PgPool,
    new_id: Uuid,
    owner_id: Uuid,
    original: &RunRow,
    tasks: &[ErroredTask],
    trace_parent: Option<&str>,
    expires_at: Option<DateTime<Utc>>,
) -> sqlx::Result<RunRow> {
    let mut models: Vec<Uuid> = Vec::new();
    for t in tasks {
        if !models.contains(&t.provider_model_id) {
            models.push(t.provider_model_id);
        }
    }
    let mut samples: Vec<Uuid> = tasks.iter().map(|t| t.sample_id).collect();
    samples.sort_unstable();
    samples.dedup();
    let total = i32::try_from(tasks.len()).unwrap_or(i32::MAX);
    let sample_count = i32::try_from(samples.len()).unwrap_or(i32::MAX);
    let model_count = i32::try_from(models.len()).unwrap_or(i32::MAX);

    let mut tx = pool.begin().await?;
    let row = sqlx::query_as!(
        RunRow,
        r#"INSERT INTO runs (id, owner_id, owner_role, eval_id, eval_name, eval_version, eval_version_id,
                             dataset_version_id, dataset_name, prompt_template, scorer_type, scorer_config,
                             max_output_tokens, status, sample_count, model_count, total_tasks,
                             expanded_samples, started_at, retry_of, judge, trace_parent,
                             expires_at)
           SELECT $1, $2, owner_role, eval_id, eval_name, eval_version, eval_version_id,
                  dataset_version_id, dataset_name, prompt_template, scorer_type, scorer_config,
                  max_output_tokens, 'running', $4, $5, $6, $4, now(), id, judge, $7, $8
           FROM runs WHERE id = $3
           RETURNING *"#,
        new_id,
        owner_id,
        original.id,
        sample_count,
        model_count,
        total,
        trace_parent,
        expires_at,
    )
    .fetch_one(&mut *tx)
    .await?;
    for (position, model) in models.iter().enumerate() {
        let n = tasks.iter().filter(|t| t.provider_model_id == *model).count();
        sqlx::query!(
            r#"INSERT INTO run_models (run_id, provider_model_id, position, provider, model_name, display_name,
                                      price_in_micros_per_mtok, price_out_micros_per_mtok, total,
                                      rpm_limit, tpm_limit)
               SELECT $1, provider_model_id, $3, provider, model_name, display_name,
                      price_in_micros_per_mtok, price_out_micros_per_mtok, $4, rpm_limit, tpm_limit
               FROM run_models WHERE run_id = $2 AND provider_model_id = $5"#,
            new_id,
            original.id,
            position as i16,
            i32::try_from(n).unwrap_or(i32::MAX),
            model,
        )
        .execute(&mut *tx)
        .await?;
    }
    let ids: Vec<Uuid> = tasks.iter().map(|_| prill_common::id::new_id()).collect();
    let model_ids: Vec<Uuid> = tasks.iter().map(|t| t.provider_model_id).collect();
    let sample_ids: Vec<Uuid> = tasks.iter().map(|t| t.sample_id).collect();
    let ordinals: Vec<i32> = tasks.iter().map(|t| t.sample_ordinal).collect();
    let prompts: Vec<String> = tasks.iter().map(|t| t.prompt.clone()).collect();
    let expected: Vec<Option<String>> = tasks.iter().map(|t| t.expected.clone()).collect();
    sqlx::query!(
        r#"INSERT INTO tasks (id, run_id, provider_model_id, sample_id, sample_ordinal, prompt, expected)
           SELECT u.id, $2, u.model, u.sample, u.ordinal, u.prompt, u.expected
           FROM UNNEST($1::uuid[], $3::uuid[], $4::uuid[], $5::int4[], $6::text[], $7::text[])
                AS u(id, model, sample, ordinal, prompt, expected)"#,
        &ids,
        new_id,
        &model_ids,
        &sample_ids,
        &ordinals,
        &prompts,
        &expected as &[Option<String>],
    )
    .execute(&mut *tx)
    .await?;
    queue_run_event(&mut tx, new_id, "started").await?;
    tx.commit().await?;
    Ok(row)
}

/// A member's runs that haven't reached a final status.
pub async fn unfinished_runs_of(pool: &PgPool, owner_id: Uuid) -> sqlx::Result<i64> {
    sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM runs
           WHERE owner_id = $1 AND status IN ('pending', 'expanding', 'running', 'cancelling')"#,
        owner_id
    )
    .fetch_one(pool)
    .await
}

/// Runs a member started in the last 24 hours, whatever became of them.
pub async fn runs_in_last_day(pool: &PgPool, owner_id: Uuid) -> sqlx::Result<i64> {
    sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM runs
           WHERE owner_id = $1 AND created_at > now() - interval '24 hours'"#,
        owner_id
    )
    .fetch_one(pool)
    .await
}

// ---------- guests' runs ----------

/// Expired runs that are still going.
pub async fn expired_unfinished_runs(pool: &PgPool, limit: i64) -> sqlx::Result<Vec<Uuid>> {
    sqlx::query_scalar!(
        r#"SELECT id FROM runs
           WHERE expires_at < now() AND status IN ('pending', 'expanding', 'running')
           ORDER BY expires_at LIMIT $1"#,
        limit
    )
    .fetch_all(pool)
    .await
}

/// Deletes one run that expired before `cutoff`, with its tasks and events.
/// It must have finished and announced it, unless it expired before `stuck`:
/// then it is never going to. Returns whether there was one.
pub async fn delete_expired_run(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    stuck: DateTime<Utc>,
) -> sqlx::Result<bool> {
    let mut tx = pool.begin().await?;
    let Some(id) = sqlx::query_scalar!(
        r#"SELECT id FROM runs r
           WHERE expires_at < $1
             AND (expires_at < $2
                  OR (status IN ('completed', 'failed', 'cancelled')
                      AND NOT EXISTS (SELECT 1 FROM run_events e
                                      WHERE e.run_id = r.id AND e.published_at IS NULL)))
           ORDER BY expires_at LIMIT 1
           FOR UPDATE SKIP LOCKED"#,
        cutoff,
        stuck
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(false);
    };
    sqlx::query!("DELETE FROM tasks WHERE run_id = $1", id).execute(&mut *tx).await?;
    sqlx::query!("DELETE FROM run_events WHERE run_id = $1", id).execute(&mut *tx).await?;
    sqlx::query!("DELETE FROM runs WHERE id = $1", id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(true)
}
