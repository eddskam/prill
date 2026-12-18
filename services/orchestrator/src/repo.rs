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
}

#[derive(Debug, Clone)]
pub struct RunModelRow {
    pub provider_model_id: Uuid,
    pub provider: String,
    pub model_name: String,
    pub display_name: String,
    pub succeeded: i32,
    pub failed: i32,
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
}

pub struct NewRunModel {
    pub provider_model_id: Uuid,
    pub provider: &'static str,
    pub model_name: String,
    pub display_name: String,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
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
                             max_output_tokens, sample_count, model_count, total_tasks)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $14::int4 * $15::int4)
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
    )
    .fetch_one(&mut *tx)
    .await?;
    for (position, m) in models.iter().enumerate() {
        sqlx::query!(
            r#"INSERT INTO run_models (run_id, provider_model_id, position, provider, model_name, display_name,
                                      price_in_micros_per_mtok, price_out_micros_per_mtok)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)"#,
            run.id,
            m.provider_model_id,
            position as i16,
            m.provider,
            m.model_name,
            m.display_name,
            m.price_in_micros_per_mtok,
            m.price_out_micros_per_mtok,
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
        r#"SELECT provider_model_id, provider, model_name, display_name, succeeded, failed
           FROM run_models WHERE run_id = $1 ORDER BY position"#,
        run_id
    )
    .fetch_all(db)
    .await
}

/// Newest first, keyset-paginated on id (UUIDv7, so time-ordered).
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
           WHERE ($1::uuid IS NULL OR owner_id = $1)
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
    pub scorer_type: String,
    pub scorer_config: serde_json::Value,
    pub max_output_tokens: i32,
}

/// Locks the oldest pending tasks for publishing. `SKIP LOCKED` means a
/// second relay takes the next batch instead of waiting or double-publishing.
pub async fn claim_pending_tasks(
    tx: &mut Transaction<'_, Postgres>,
    limit: i64,
) -> sqlx::Result<Vec<OutboxRow>> {
    sqlx::query_as!(
        OutboxRow,
        r#"SELECT t.id, t.run_id, t.attempt, t.sample_id, t.sample_ordinal, t.prompt, t.expected, t.created_at,
                  t.provider_model_id, m.provider, m.model_name, r.scorer_type, r.scorer_config,
                  r.max_output_tokens
           FROM tasks t
           JOIN runs r ON r.id = t.run_id
           JOIN run_models m ON m.run_id = t.run_id AND m.provider_model_id = t.provider_model_id
           WHERE t.status = 'pending'
           ORDER BY t.id
           LIMIT $1
           FOR UPDATE OF t SKIP LOCKED"#,
        limit
    )
    .fetch_all(&mut **tx)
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
    let status = if o.succeeded { "succeeded" } else { "failed" };
    let (ok, bad) = if o.succeeded { (1, 0) } else { (0, 1) };
    let mut tx = pool.begin().await?;
    let Some(task) = sqlx::query!(
        r#"UPDATE tasks SET status = $2, error_kind = $3, error_message = $4, finished_at = now()
           WHERE id = $1 AND status IN ('pending', 'queued')
           RETURNING run_id, provider_model_id"#,
        o.task_id,
        status,
        o.error_kind,
        o.error_message
    )
    .fetch_optional(&mut *tx)
    .await?
    else {
        return Ok(Recorded::Duplicate);
    };
    sqlx::query!(
        r#"UPDATE run_models SET succeeded = succeeded + $3, failed = failed + $4
           WHERE run_id = $1 AND provider_model_id = $2"#,
        task.run_id,
        task.provider_model_id,
        ok,
        bad
    )
    .execute(&mut *tx)
    .await?;
    // Only a fully expanded ('running') run can complete here; a run still
    // expanding completes in finish_expansion.
    let run_status = sqlx::query_scalar!(
        r#"UPDATE runs SET
             succeeded = succeeded + $2,
             failed = failed + $3,
             status = CASE WHEN status = 'running' AND succeeded + failed + 1 >= total_tasks
                           THEN 'completed' ELSE status END,
             finished_at = CASE WHEN status = 'running' AND succeeded + failed + 1 >= total_tasks
                                THEN now() ELSE finished_at END,
             updated_at = now()
           WHERE id = $1
           RETURNING status"#,
        task.run_id,
        ok,
        bad
    )
    .fetch_one(&mut *tx)
    .await?;
    // Only the last task's result moves the run to completed, so this
    // happens once per run.
    let run_completed = run_status == "completed";
    if run_completed {
        queue_run_event(&mut tx, task.run_id, "finished").await?;
    }
    tx.commit().await?;
    Ok(Recorded::Applied { run_completed })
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
}

pub async fn run_model_info(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<RunModelInfoRow>> {
    sqlx::query_as!(
        RunModelInfoRow,
        r#"SELECT provider_model_id, provider, model_name, display_name,
                  price_in_micros_per_mtok, price_out_micros_per_mtok
           FROM run_models WHERE run_id = $1 ORDER BY position"#,
        run_id
    )
    .fetch_all(db)
    .await
}
