//! Database access. Every query is checked against the schema at compile
//! time (`sqlx::query!`); the metadata lives in `.sqlx/`.

use chrono::{DateTime, Utc};
use sqlx::{PgExecutor, PgPool};
use uuid::Uuid;

use crate::service::cost_micros;

// ---------- writes (from Kafka) ----------

pub struct StartedRun<'a> {
    pub run_id: Uuid,
    pub owner_id: Uuid,
    pub eval_id: Uuid,
    pub eval_name: &'a str,
    pub eval_version: i32,
    pub dataset_name: &'a str,
    pub total_tasks: i32,
    pub created_at: DateTime<Utc>,
    pub models: Vec<StartedModel<'a>>,
    pub judge: Option<StartedJudge<'a>>,
}

/// An llm_judge run's judge, priced at the run's creation.
pub struct StartedJudge<'a> {
    pub display_name: &'a str,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
}

pub struct StartedModel<'a> {
    /// This model's share of the run's tasks.
    pub total: i32,
    pub provider_model_id: Uuid,
    pub provider: &'a str,
    pub model_name: &'a str,
    pub display_name: &'a str,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
}

/// Fills in a run's details. Idempotent: replaying the event rewrites the
/// same values, and counters (which results own) are never touched.
pub async fn apply_run_started(pool: &PgPool, r: &StartedRun<'_>) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query!(
        r#"INSERT INTO runs (id, owner_id, eval_id, eval_name, eval_version, dataset_name, total_tasks, created_at,
                             judge_display_name, judge_price_in_micros_per_mtok, judge_price_out_micros_per_mtok)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
           ON CONFLICT (id) DO UPDATE SET
             owner_id = EXCLUDED.owner_id, eval_id = EXCLUDED.eval_id, eval_name = EXCLUDED.eval_name,
             eval_version = EXCLUDED.eval_version, dataset_name = EXCLUDED.dataset_name,
             total_tasks = EXCLUDED.total_tasks, created_at = EXCLUDED.created_at,
             judge_display_name = EXCLUDED.judge_display_name,
             judge_price_in_micros_per_mtok = EXCLUDED.judge_price_in_micros_per_mtok,
             judge_price_out_micros_per_mtok = EXCLUDED.judge_price_out_micros_per_mtok,
             updated_at = now()"#,
        r.run_id,
        r.owner_id,
        r.eval_id,
        r.eval_name,
        r.eval_version,
        r.dataset_name,
        r.total_tasks,
        r.created_at,
        r.judge.as_ref().map(|j| j.display_name),
        r.judge.as_ref().map_or(0, |j| j.price_in_micros_per_mtok),
        r.judge.as_ref().map_or(0, |j| j.price_out_micros_per_mtok),
    )
    .execute(&mut *tx)
    .await?;
    for (position, m) in r.models.iter().enumerate() {
        sqlx::query!(
            r#"INSERT INTO run_models (run_id, provider_model_id, position, provider, model_name, display_name,
                                      price_in_micros_per_mtok, price_out_micros_per_mtok, total)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
               ON CONFLICT (run_id, provider_model_id) DO UPDATE SET
                 position = EXCLUDED.position, provider = EXCLUDED.provider, model_name = EXCLUDED.model_name,
                 display_name = EXCLUDED.display_name,
                 price_in_micros_per_mtok = EXCLUDED.price_in_micros_per_mtok,
                 price_out_micros_per_mtok = EXCLUDED.price_out_micros_per_mtok,
                 total = EXCLUDED.total"#,
            r.run_id,
            m.provider_model_id,
            position as i16,
            m.provider,
            m.model_name,
            m.display_name,
            m.price_in_micros_per_mtok,
            m.price_out_micros_per_mtok,
            m.total,
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await
}

/// Applies a run's cancellation marker: the run is closed, and results that
/// arrive after this are ignored. Idempotent.
pub async fn apply_run_cancelled(pool: &PgPool, run_id: Uuid, at: DateTime<Utc>) -> sqlx::Result<()> {
    sqlx::query!(
        r#"INSERT INTO runs (id, state, closed, finished_at) VALUES ($1, 'cancelled', true, $2)
           ON CONFLICT (id) DO UPDATE SET
             state = 'cancelled', closed = true,
             finished_at = coalesce(runs.finished_at, EXCLUDED.finished_at), updated_at = now()"#,
        run_id,
        at
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn apply_run_finished(
    pool: &PgPool,
    run_id: Uuid,
    state: &str,
    failure_reason: Option<&str>,
    total_tasks: i32,
    finished_at: DateTime<Utc>,
) -> sqlx::Result<()> {
    sqlx::query!(
        r#"INSERT INTO runs (id, state, failure_reason, total_tasks, finished_at)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (id) DO UPDATE SET
             state = EXCLUDED.state, failure_reason = EXCLUDED.failure_reason,
             total_tasks = EXCLUDED.total_tasks, finished_at = EXCLUDED.finished_at, updated_at = now()"#,
        run_id,
        state,
        failure_reason,
        total_tasks,
        finished_at,
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub struct NewResult<'a> {
    pub task_id: Uuid,
    pub run_id: Uuid,
    pub provider_model_id: Uuid,
    pub sample_id: Uuid,
    pub sample_ordinal: i32,
    pub attempt: i32,
    pub worker_id: &'a str,
    pub prompt: &'a str,
    pub expected: Option<&'a str>,
    /// "passed", "failed" or "errored".
    pub outcome: &'static str,
    pub output: Option<&'a str>,
    pub score: Option<f64>,
    pub score_detail: &'a str,
    pub latency_ms: Option<i32>,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub provider_calls: i32,
    /// What the LLM judge used grading this task.
    pub judge_input_tokens: i32,
    pub judge_output_tokens: i32,
    pub error_kind: Option<&'a str>,
    pub error_message: Option<&'a str>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// Records a task's result and bumps its model's counters, once. Returns
/// `false` for a task that already has a result (a redelivery, or a later
/// attempt), or whose run was closed by a cancellation: nothing changes.
/// What recording a result cost, by the prices the run fixed (zero until
/// its `RunStarted` arrives), for metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedCost {
    pub model: String,
    pub cost_micros: u64,
    pub judge: String,
    pub judge_cost_micros: u64,
}

/// Records a result once. `None` for a duplicate, or a result of a run
/// that was cancelled.
pub async fn record_result(pool: &PgPool, r: &NewResult<'_>) -> sqlx::Result<Option<RecordedCost>> {
    let mut tx = pool.begin().await?;
    // The run and model may not be known yet (RunStarted still on its way).
    sqlx::query!("INSERT INTO runs (id) VALUES ($1) ON CONFLICT DO NOTHING", r.run_id)
        .execute(&mut *tx)
        .await?;
    let closed = sqlx::query_scalar!("SELECT closed FROM runs WHERE id = $1 FOR SHARE", r.run_id)
        .fetch_one(&mut *tx)
        .await?;
    if closed {
        return Ok(None);
    }
    sqlx::query!(
        "INSERT INTO run_models (run_id, provider_model_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        r.run_id,
        r.provider_model_id
    )
    .execute(&mut *tx)
    .await?;
    let inserted = sqlx::query_scalar!(
        r#"INSERT INTO task_results (task_id, run_id, provider_model_id, sample_id, sample_ordinal, attempt,
                                    worker_id, prompt, expected, outcome, output, score, score_detail,
                                    latency_ms, input_tokens, output_tokens, provider_calls, error_kind,
                                    error_message, finished_at, judge_input_tokens, judge_output_tokens)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20,
                   $21, $22)
           ON CONFLICT (task_id) DO NOTHING
           RETURNING task_id"#,
        r.task_id,
        r.run_id,
        r.provider_model_id,
        r.sample_id,
        r.sample_ordinal,
        r.attempt,
        r.worker_id,
        r.prompt,
        r.expected,
        r.outcome,
        r.output,
        r.score,
        r.score_detail,
        r.latency_ms,
        r.input_tokens,
        r.output_tokens,
        r.provider_calls,
        r.error_kind,
        r.error_message,
        r.finished_at,
        r.judge_input_tokens,
        r.judge_output_tokens,
    )
    .fetch_optional(&mut *tx)
    .await?
    .is_some();
    if !inserted {
        return Ok(None);
    }
    let (passed, failed, errored) = match r.outcome {
        "passed" => (1, 0, 0),
        "failed" => (0, 1, 0),
        _ => (0, 0, 1),
    };
    let model = sqlx::query!(
        r#"UPDATE run_models SET
             passed = passed + $3, failed = failed + $4, errored = errored + $5,
             score_sum = score_sum + $6, input_tokens = input_tokens + $7, output_tokens = output_tokens + $8,
             judge_input_tokens = judge_input_tokens + $9, judge_output_tokens = judge_output_tokens + $10
           WHERE run_id = $1 AND provider_model_id = $2
           RETURNING display_name, price_in_micros_per_mtok, price_out_micros_per_mtok"#,
        r.run_id,
        r.provider_model_id,
        passed,
        failed,
        errored,
        r.score.unwrap_or(0.0),
        i64::from(r.input_tokens),
        i64::from(r.output_tokens),
        i64::from(r.judge_input_tokens),
        i64::from(r.judge_output_tokens),
    )
    .fetch_one(&mut *tx)
    .await?;
    let run = sqlx::query!(
        r#"UPDATE runs SET updated_at = now() WHERE id = $1
           RETURNING judge_display_name, judge_price_in_micros_per_mtok, judge_price_out_micros_per_mtok"#,
        r.run_id
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(RecordedCost {
        model: model.display_name.unwrap_or_default(),
        cost_micros: cost_micros(
            i64::from(r.input_tokens),
            i64::from(r.output_tokens),
            model.price_in_micros_per_mtok,
            model.price_out_micros_per_mtok,
        ),
        judge: run.judge_display_name.unwrap_or_default(),
        judge_cost_micros: cost_micros(
            i64::from(r.judge_input_tokens),
            i64::from(r.judge_output_tokens),
            run.judge_price_in_micros_per_mtok,
            run.judge_price_out_micros_per_mtok,
        ),
    }))
}

// ---------- reads ----------

#[derive(Debug, Clone)]
pub struct RunRow {
    pub id: Uuid,
    pub owner_id: Option<Uuid>,
    pub total_tasks: i32,
    pub state: String,
    /// The cancellation marker has been applied.
    pub closed: bool,
    pub failure_reason: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// `owner = None` means no owner restriction (admin access). A run whose
/// owner isn't known yet is visible to admins only.
pub async fn get_run(db: impl PgExecutor<'_>, id: Uuid, owner: Option<Uuid>) -> sqlx::Result<Option<RunRow>> {
    sqlx::query_as!(
        RunRow,
        r#"SELECT id, owner_id, total_tasks, state, closed, failure_reason, updated_at FROM runs
           WHERE id = $1 AND ($2::uuid IS NULL OR owner_id = $2)"#,
        id,
        owner
    )
    .fetch_optional(db)
    .await
}

#[derive(Debug, Clone)]
pub struct ModelRow {
    pub provider_model_id: Uuid,
    pub provider: Option<String>,
    pub model_name: Option<String>,
    pub display_name: Option<String>,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
    pub total: i32,
    pub passed: i32,
    pub failed: i32,
    pub errored: i32,
    pub score_sum: f64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub judge_input_tokens: i64,
    pub judge_output_tokens: i64,
}

pub async fn run_models(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<ModelRow>> {
    sqlx::query_as!(
        ModelRow,
        r#"SELECT provider_model_id, provider, model_name, display_name, price_in_micros_per_mtok,
                  price_out_micros_per_mtok, total, passed, failed, errored, score_sum, input_tokens, output_tokens,
                  judge_input_tokens, judge_output_tokens
           FROM run_models WHERE run_id = $1
           ORDER BY position NULLS LAST, provider_model_id"#,
        run_id
    )
    .fetch_all(db)
    .await
}

#[derive(Debug, Clone, Default)]
pub struct JudgeRow {
    pub display_name: Option<String>,
    pub price_in_micros_per_mtok: i64,
    pub price_out_micros_per_mtok: i64,
}

/// The run's judge, if it has one (and its RunStarted has arrived).
pub async fn run_judge(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Option<JudgeRow>> {
    sqlx::query_as!(
        JudgeRow,
        r#"SELECT judge_display_name AS display_name, judge_price_in_micros_per_mtok AS price_in_micros_per_mtok,
                  judge_price_out_micros_per_mtok AS price_out_micros_per_mtok
           FROM runs WHERE id = $1 AND judge_display_name IS NOT NULL"#,
        run_id
    )
    .fetch_optional(db)
    .await
}

pub struct Throughput {
    /// Results recorded in the last 30 seconds.
    pub recent: i64,
    /// When the run's first result was recorded.
    pub first: Option<DateTime<Utc>>,
}

pub async fn throughput(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Throughput> {
    let row = sqlx::query!(
        r#"SELECT
             (SELECT count(*) FROM task_results
              WHERE run_id = $1 AND recorded_at > now() - interval '30 seconds') AS "recent!",
             (SELECT min(recorded_at) FROM task_results WHERE run_id = $1) AS first"#,
        run_id
    )
    .fetch_one(db)
    .await?;
    Ok(Throughput { recent: row.recent, first: row.first })
}

pub struct LatencyRow {
    pub provider_model_id: Uuid,
    pub p50: Option<i32>,
    pub p95: Option<i32>,
}

/// Exact percentiles over the tasks that got an answer, per model.
pub async fn latency_percentiles(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<LatencyRow>> {
    sqlx::query_as!(
        LatencyRow,
        r#"SELECT provider_model_id,
                  percentile_disc(0.5) WITHIN GROUP (ORDER BY latency_ms) AS p50,
                  percentile_disc(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95
           FROM task_results
           WHERE run_id = $1 AND outcome <> 'errored' AND latency_ms IS NOT NULL
           GROUP BY provider_model_id"#,
        run_id
    )
    .fetch_all(db)
    .await
}

pub struct ErrorRow {
    pub provider_model_id: Uuid,
    pub kind: String,
    pub count: i64,
}

pub async fn error_counts(db: impl PgExecutor<'_>, run_id: Uuid) -> sqlx::Result<Vec<ErrorRow>> {
    sqlx::query_as!(
        ErrorRow,
        r#"SELECT provider_model_id, coalesce(error_kind, 'unknown') AS "kind!", count(*) AS "count!"
           FROM task_results
           WHERE run_id = $1 AND outcome = 'errored'
           GROUP BY provider_model_id, error_kind
           ORDER BY provider_model_id, count(*) DESC"#,
        run_id
    )
    .fetch_all(db)
    .await
}

#[derive(Debug, Clone)]
pub struct ResultRow {
    pub task_id: Uuid,
    pub provider_model_id: Uuid,
    pub sample_id: Uuid,
    pub sample_ordinal: i32,
    pub attempt: i32,
    pub worker_id: String,
    pub prompt: String,
    pub expected: Option<String>,
    pub outcome: String,
    pub output: Option<String>,
    pub score: Option<f64>,
    pub score_detail: String,
    pub latency_ms: Option<i32>,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub error_kind: Option<String>,
    pub error_message: Option<String>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// One page of results in dataset order, after the `(ordinal, model)` key.
pub async fn list_results(
    db: impl PgExecutor<'_>,
    run_id: Uuid,
    model: Option<Uuid>,
    outcome: Option<&str>,
    after: Option<(i32, Uuid)>,
    limit: i64,
) -> sqlx::Result<Vec<ResultRow>> {
    let (after_ordinal, after_model) = after.unzip();
    sqlx::query_as!(
        ResultRow,
        r#"SELECT task_id, provider_model_id, sample_id, sample_ordinal, attempt, worker_id, prompt, expected,
                  outcome, output, score, score_detail, latency_ms, input_tokens, output_tokens, error_kind,
                  error_message, finished_at
           FROM task_results
           WHERE run_id = $1
             AND ($2::uuid IS NULL OR provider_model_id = $2)
             AND ($3::text IS NULL OR outcome = $3)
             AND ($4::int4 IS NULL OR (sample_ordinal, provider_model_id) > ($4, $5))
           ORDER BY sample_ordinal, provider_model_id
           LIMIT $6"#,
        run_id,
        model,
        outcome,
        after_ordinal,
        after_model,
        limit
    )
    .fetch_all(db)
    .await
}

// ---------- comparing two runs ----------

/// One side of a comparison: a model's results in a run.
#[derive(Debug, Clone, Copy)]
pub struct Side {
    pub run_id: Uuid,
    pub model_id: Uuid,
}

#[derive(Debug, Default, PartialEq)]
pub struct ComparisonCounts {
    pub compared: i64,
    pub regressed: i64,
    pub improved: i64,
    pub errored: i64,
    pub unchanged: i64,
    pub only_in_base: i64,
    pub only_in_candidate: i64,
    pub base_passed: i64,
    pub base_scored: i64,
    pub candidate_passed: i64,
    pub candidate_scored: i64,
    pub mean_score_delta: Option<f64>,
}

/// How each sample changed between the two sides, counted. The outcome
/// rules are the same as `compared_samples`' `change` column.
pub async fn compare_counts(
    db: impl PgExecutor<'_>,
    base: Side,
    candidate: Side,
) -> sqlx::Result<ComparisonCounts> {
    sqlx::query_as!(
        ComparisonCounts,
        r#"WITH b AS (SELECT sample_id, outcome, score FROM task_results
                      WHERE run_id = $1 AND provider_model_id = $2),
                c AS (SELECT sample_id, outcome, score FROM task_results
                      WHERE run_id = $3 AND provider_model_id = $4)
           SELECT
             count(*) FILTER (WHERE b.outcome IS NOT NULL AND c.outcome IS NOT NULL) AS "compared!",
             count(*) FILTER (WHERE b.outcome = 'passed' AND c.outcome = 'failed') AS "regressed!",
             count(*) FILTER (WHERE b.outcome = 'failed' AND c.outcome = 'passed') AS "improved!",
             count(*) FILTER (WHERE b.outcome IS NOT NULL AND c.outcome IS NOT NULL
                              AND (b.outcome = 'errored' OR c.outcome = 'errored')) AS "errored!",
             count(*) FILTER (WHERE b.outcome = c.outcome AND b.outcome <> 'errored') AS "unchanged!",
             count(*) FILTER (WHERE c.outcome IS NULL) AS "only_in_base!",
             count(*) FILTER (WHERE b.outcome IS NULL) AS "only_in_candidate!",
             count(*) FILTER (WHERE c.outcome IS NOT NULL AND b.outcome = 'passed') AS "base_passed!",
             count(*) FILTER (WHERE c.outcome IS NOT NULL AND b.outcome IN ('passed', 'failed')) AS "base_scored!",
             count(*) FILTER (WHERE b.outcome IS NOT NULL AND c.outcome = 'passed') AS "candidate_passed!",
             count(*) FILTER (WHERE b.outcome IS NOT NULL AND c.outcome IN ('passed', 'failed'))
               AS "candidate_scored!",
             avg(c.score - b.score) AS mean_score_delta
           FROM b FULL JOIN c ON b.sample_id = c.sample_id"#,
        base.run_id,
        base.model_id,
        candidate.run_id,
        candidate.model_id
    )
    .fetch_one(db)
    .await
}

/// One sample in both runs: how it changed, and the page key.
#[derive(Debug, Clone, PartialEq)]
pub struct ComparedRow {
    pub sample_id: Uuid,
    pub sample_ordinal: i32,
    pub change: String,
    pub score_delta: Option<f64>,
    /// `|score_delta|`, or -1 without one: the sort key, largest first.
    pub magnitude: f64,
}

/// One page of samples present in both runs, biggest score change first
/// (then in dataset order), after the `(magnitude, ordinal)` key.
pub async fn compared_samples(
    db: impl PgExecutor<'_>,
    base: Side,
    candidate: Side,
    change: Option<&str>,
    after: Option<(f64, i32)>,
    limit: i64,
) -> sqlx::Result<Vec<ComparedRow>> {
    let (after_magnitude, after_ordinal) = after.unzip();
    sqlx::query_as!(
        ComparedRow,
        r#"SELECT sample_id AS "sample_id!", sample_ordinal AS "sample_ordinal!", change AS "change!",
                  score_delta, magnitude AS "magnitude!"
           FROM (
             SELECT b.sample_id, b.sample_ordinal,
                    CASE WHEN b.outcome = 'errored' OR c.outcome = 'errored' THEN 'errored'
                         WHEN b.outcome = 'passed' AND c.outcome = 'failed' THEN 'regressed'
                         WHEN b.outcome = 'failed' AND c.outcome = 'passed' THEN 'improved'
                         ELSE 'unchanged' END AS change,
                    c.score - b.score AS score_delta,
                    coalesce(abs(c.score - b.score), -1) AS magnitude
             FROM task_results b
             JOIN task_results c
               ON c.run_id = $3 AND c.provider_model_id = $4 AND c.sample_id = b.sample_id
             WHERE b.run_id = $1 AND b.provider_model_id = $2
           ) s
           WHERE ($5::text IS NULL OR change = $5)
             AND ($6::float8 IS NULL OR magnitude < $6 OR (magnitude = $6 AND sample_ordinal > $7))
           ORDER BY magnitude DESC, sample_ordinal
           LIMIT $8"#,
        base.run_id,
        base.model_id,
        candidate.run_id,
        candidate.model_id,
        change,
        after_magnitude,
        after_ordinal,
        limit
    )
    .fetch_all(db)
    .await
}

/// A side's results for some samples, in no particular order.
pub async fn results_for_samples(
    db: impl PgExecutor<'_>,
    side: Side,
    sample_ids: &[Uuid],
) -> sqlx::Result<Vec<ResultRow>> {
    sqlx::query_as!(
        ResultRow,
        r#"SELECT task_id, provider_model_id, sample_id, sample_ordinal, attempt, worker_id, prompt, expected,
                  outcome, output, score, score_detail, latency_ms, input_tokens, output_tokens, error_kind,
                  error_message, finished_at
           FROM task_results
           WHERE run_id = $1 AND provider_model_id = $2 AND sample_id = ANY($3)"#,
        side.run_id,
        side.model_id,
        sample_ids
    )
    .fetch_all(db)
    .await
}
