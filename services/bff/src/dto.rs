//! The public JSON shapes. They are deliberately separate from the internal
//! protobuf types, so the REST API can stay stable while internal contracts
//! change: timestamps become RFC 3339 strings, enums become lowercase
//! strings, and embedded JSON becomes real JSON.

use chrono::{DateTime, Utc};
use prill_proto::catalog::v1 as pb;
use prill_proto::orchestrator::v1 as opb;
use prill_proto::results::v1 as rpb;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ts_rs::TS;

use crate::auth::Role;
use crate::error::ApiError;

fn ts(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or_default()
}

fn json_or_null(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or(Value::Null)
}

#[derive(Serialize, TS)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// Pass back as `cursor` to get the next page; absent on the last page.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub next_cursor: Option<String>,
}

impl<T> Page<T> {
    pub fn new(items: Vec<T>, next_cursor: String) -> Self {
        Self { items, next_cursor: (!next_cursor.is_empty()).then_some(next_cursor) }
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct PageQuery {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

impl From<PageQuery> for pb::PageRequest {
    fn from(q: PageQuery) -> Self {
        Self { limit: q.limit.unwrap_or(0), cursor: q.cursor.unwrap_or_default() }
    }
}

// ---------- users & auth ----------

#[derive(Serialize, TS)]
pub struct User {
    pub id: String,
    pub email: String,
    pub role: Role,
    pub created_at: DateTime<Utc>,
    /// Guests only: when their account ends and everything in it is deleted.
    pub expires_at: Option<DateTime<Utc>>,
}

impl TryFrom<pb::User> for User {
    type Error = ApiError;
    fn try_from(u: pb::User) -> Result<Self, ApiError> {
        Ok(Self {
            role: Role::from_proto(u.role).ok_or_else(ApiError::internal)?,
            id: u.id,
            email: u.email,
            created_at: ts(u.created_at_ms),
            expires_at: ts_opt(u.expires_at_ms),
        })
    }
}

#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub email: String,
    pub password: String,
}

#[derive(Serialize, TS)]
pub struct Session {
    pub user: User,
    /// Also set as an httpOnly cookie; returned for non-browser clients.
    pub access_token: String,
    pub token_type: &'static str,
    pub expires_in: u64,
}

/// A visitor's new guest account.
#[derive(Serialize, TS)]
pub struct GuestSession {
    #[serde(flatten)]
    #[ts(flatten)]
    pub session: Session,
    /// A sample run already in progress, to land on. `null` if none could
    /// be started.
    pub run_id: Option<String>,
}

/// The ways into this server.
#[derive(Serialize, TS)]
pub struct AuthOptions {
    /// Anyone may create an account.
    pub signup: bool,
    /// Visitors may try it as a guest.
    pub guest: bool,
}

// ---------- provider models ----------

#[derive(Debug, Clone, Copy, Serialize, Deserialize, TS)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    Anthropic,
    Openai,
    Ollama,
    Mock,
}

impl Provider {
    fn to_proto(self) -> pb::Provider {
        match self {
            Self::Anthropic => pb::Provider::Anthropic,
            Self::Openai => pb::Provider::Openai,
            Self::Ollama => pb::Provider::Ollama,
            Self::Mock => pb::Provider::Mock,
        }
    }

    fn from_proto(v: i32) -> Option<Self> {
        match pb::Provider::try_from(v).ok()? {
            pb::Provider::Anthropic => Some(Self::Anthropic),
            pb::Provider::Openai => Some(Self::Openai),
            pb::Provider::Ollama => Some(Self::Ollama),
            pb::Provider::Mock => Some(Self::Mock),
            pb::Provider::Unspecified => None,
        }
    }
}

#[derive(Serialize, TS)]
pub struct ProviderModel {
    pub id: String,
    pub provider: Provider,
    pub model_name: String,
    pub display_name: String,
    pub rpm_limit: u32,
    pub tpm_limit: u32,
    pub price_in_micros_per_mtok: u64,
    pub price_out_micros_per_mtok: u64,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl TryFrom<pb::ProviderModel> for ProviderModel {
    type Error = ApiError;
    fn try_from(m: pb::ProviderModel) -> Result<Self, ApiError> {
        Ok(Self {
            provider: Provider::from_proto(m.provider).ok_or_else(ApiError::internal)?,
            id: m.id,
            model_name: m.model_name,
            display_name: m.display_name,
            rpm_limit: m.rpm_limit,
            tpm_limit: m.tpm_limit,
            price_in_micros_per_mtok: m.price_in_micros_per_mtok,
            price_out_micros_per_mtok: m.price_out_micros_per_mtok,
            enabled: m.enabled,
            created_at: ts(m.created_at_ms),
            updated_at: ts(m.updated_at_ms),
        })
    }
}

#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct CreateProviderModel {
    pub provider: Provider,
    pub model_name: String,
    #[serde(default)]
    #[ts(optional)]
    #[ts(as = "Option<String>")]
    pub display_name: String,
    pub rpm_limit: u32,
    pub tpm_limit: u32,
    pub price_in_micros_per_mtok: u64,
    pub price_out_micros_per_mtok: u64,
}

impl CreateProviderModel {
    pub fn into_proto(self, caller: Option<pb::Caller>) -> pb::CreateProviderModelRequest {
        pb::CreateProviderModelRequest {
            caller,
            provider: self.provider.to_proto() as i32,
            model_name: self.model_name,
            display_name: self.display_name,
            rpm_limit: self.rpm_limit,
            tpm_limit: self.tpm_limit,
            price_in_micros_per_mtok: self.price_in_micros_per_mtok,
            price_out_micros_per_mtok: self.price_out_micros_per_mtok,
        }
    }
}

#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
#[ts(optional_fields)]
pub struct UpdateProviderModel {
    pub display_name: Option<String>,
    pub rpm_limit: Option<u32>,
    pub tpm_limit: Option<u32>,
    pub price_in_micros_per_mtok: Option<u64>,
    pub price_out_micros_per_mtok: Option<u64>,
    pub enabled: Option<bool>,
}

impl UpdateProviderModel {
    pub fn into_proto(self, caller: Option<pb::Caller>, id: String) -> pb::UpdateProviderModelRequest {
        pb::UpdateProviderModelRequest {
            caller,
            id,
            display_name: self.display_name,
            rpm_limit: self.rpm_limit,
            tpm_limit: self.tpm_limit,
            price_in_micros_per_mtok: self.price_in_micros_per_mtok,
            price_out_micros_per_mtok: self.price_out_micros_per_mtok,
            enabled: self.enabled,
        }
    }
}

// ---------- datasets ----------

#[derive(Serialize, TS)]
pub struct Dataset {
    pub id: String,
    pub owner_id: String,
    pub name: String,
    pub description: String,
    pub latest_version: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<pb::Dataset> for Dataset {
    fn from(d: pb::Dataset) -> Self {
        Self {
            id: d.id,
            owner_id: d.owner_id,
            name: d.name,
            description: d.description,
            latest_version: d.latest_version,
            created_at: ts(d.created_at_ms),
            updated_at: ts(d.updated_at_ms),
        }
    }
}

#[derive(Serialize, TS)]
pub struct DatasetVersion {
    pub id: String,
    pub dataset_id: String,
    pub version: u32,
    pub sha256: String,
    pub size_bytes: u64,
    pub sample_count: u32,
    pub created_at: DateTime<Utc>,
}

impl From<pb::DatasetVersion> for DatasetVersion {
    fn from(v: pb::DatasetVersion) -> Self {
        Self {
            id: v.id,
            dataset_id: v.dataset_id,
            version: v.version,
            sha256: v.sha256,
            size_bytes: v.size_bytes,
            sample_count: v.sample_count,
            created_at: ts(v.created_at_ms),
        }
    }
}

#[derive(Serialize, TS)]
pub struct DatasetDetail {
    pub dataset: Dataset,
    pub versions: Vec<DatasetVersion>,
}

impl TryFrom<pb::DatasetDetail> for DatasetDetail {
    type Error = ApiError;
    fn try_from(d: pb::DatasetDetail) -> Result<Self, ApiError> {
        Ok(Self {
            dataset: d.dataset.ok_or_else(ApiError::internal)?.into(),
            versions: d.versions.into_iter().map(Into::into).collect(),
        })
    }
}

#[derive(Serialize, TS)]
pub struct Sample {
    pub id: String,
    pub ordinal: u32,
    pub input: String,
    pub expected: Option<String>,
    #[ts(type = "unknown")]
    pub metadata: Value,
}

impl From<pb::Sample> for Sample {
    fn from(s: pb::Sample) -> Self {
        Self {
            metadata: json_or_null(&s.metadata_json),
            id: s.id,
            ordinal: s.ordinal,
            input: s.input,
            expected: s.expected,
        }
    }
}

// ---------- evals ----------

#[derive(Debug, Clone, Copy, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum ScorerType {
    ExactMatch,
    Regex,
    JsonSchema,
    LlmJudge,
}

impl ScorerType {
    fn to_proto(self) -> pb::ScorerType {
        match self {
            Self::ExactMatch => pb::ScorerType::ExactMatch,
            Self::Regex => pb::ScorerType::Regex,
            Self::JsonSchema => pb::ScorerType::JsonSchema,
            Self::LlmJudge => pb::ScorerType::LlmJudge,
        }
    }

    fn from_proto(v: i32) -> Option<Self> {
        match pb::ScorerType::try_from(v).ok()? {
            pb::ScorerType::ExactMatch => Some(Self::ExactMatch),
            pb::ScorerType::Regex => Some(Self::Regex),
            pb::ScorerType::JsonSchema => Some(Self::JsonSchema),
            pb::ScorerType::LlmJudge => Some(Self::LlmJudge),
            pb::ScorerType::Unspecified => None,
        }
    }
}

#[derive(Serialize, Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct Scorer {
    #[serde(rename = "type")]
    pub kind: ScorerType,
    #[serde(default = "empty_object")]
    #[ts(type = "Record<string, unknown>")]
    pub config: Value,
}

fn empty_object() -> Value {
    Value::Object(Default::default())
}

#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct EvalSpec {
    pub dataset_version_id: String,
    pub prompt_template: String,
    pub scorer: Scorer,
}

impl From<EvalSpec> for pb::EvalSpec {
    fn from(s: EvalSpec) -> Self {
        Self {
            dataset_version_id: s.dataset_version_id,
            prompt_template: s.prompt_template,
            scorer_type: s.scorer.kind.to_proto() as i32,
            scorer_config_json: s.scorer.config.to_string(),
        }
    }
}

/// Renders a prompt template against a dataset's first samples, exactly as
/// the Orchestrator will, so the eval builder can show what models receive.
#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct PreviewPrompt {
    pub dataset_version_id: String,
    pub prompt_template: String,
    /// How many samples to render (1 to 10; default 3).
    #[ts(optional)]
    pub limit: Option<u32>,
}

#[derive(Serialize, TS)]
pub struct RenderedPrompt {
    pub sample_ordinal: u32,
    pub prompt: String,
    pub expected: Option<String>,
}

#[derive(Serialize, TS)]
pub struct PromptPreview {
    pub items: Vec<RenderedPrompt>,
}

#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct CreateEval {
    pub name: String,
    #[serde(default)]
    #[ts(optional)]
    #[ts(as = "Option<String>")]
    pub description: String,
    pub dataset_version_id: String,
    pub prompt_template: String,
    pub scorer: Scorer,
}

impl CreateEval {
    pub fn into_proto(self, caller: Option<pb::Caller>) -> pb::CreateEvalRequest {
        pb::CreateEvalRequest {
            caller,
            name: self.name,
            description: self.description,
            spec: Some(
                EvalSpec {
                    dataset_version_id: self.dataset_version_id,
                    prompt_template: self.prompt_template,
                    scorer: self.scorer,
                }
                .into(),
            ),
        }
    }
}

#[derive(Serialize, TS)]
pub struct Eval {
    pub id: String,
    pub owner_id: String,
    pub name: String,
    pub description: String,
    pub latest_version: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<pb::Eval> for Eval {
    fn from(e: pb::Eval) -> Self {
        Self {
            id: e.id,
            owner_id: e.owner_id,
            name: e.name,
            description: e.description,
            latest_version: e.latest_version,
            created_at: ts(e.created_at_ms),
            updated_at: ts(e.updated_at_ms),
        }
    }
}

#[derive(Serialize, TS)]
pub struct EvalVersion {
    pub id: String,
    pub eval_id: String,
    pub version: u32,
    pub dataset_version_id: String,
    pub prompt_template: String,
    pub scorer: Scorer,
    pub created_at: DateTime<Utc>,
}

impl TryFrom<pb::EvalVersion> for EvalVersion {
    type Error = ApiError;
    fn try_from(v: pb::EvalVersion) -> Result<Self, ApiError> {
        Ok(Self {
            scorer: Scorer {
                kind: ScorerType::from_proto(v.scorer_type).ok_or_else(ApiError::internal)?,
                config: json_or_null(&v.scorer_config_json),
            },
            id: v.id,
            eval_id: v.eval_id,
            version: v.version,
            dataset_version_id: v.dataset_version_id,
            prompt_template: v.prompt_template,
            created_at: ts(v.created_at_ms),
        })
    }
}

#[derive(Serialize, TS)]
pub struct EvalDetail {
    pub eval: Eval,
    pub versions: Vec<EvalVersion>,
}

impl TryFrom<pb::EvalDetail> for EvalDetail {
    type Error = ApiError;
    fn try_from(d: pb::EvalDetail) -> Result<Self, ApiError> {
        Ok(Self {
            eval: d.eval.ok_or_else(ApiError::internal)?.into(),
            versions: d.versions.into_iter().map(TryInto::try_into).collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Serialize, TS)]
pub struct EvalSnapshot {
    pub eval: Eval,
    pub eval_version: EvalVersion,
    pub dataset_name: String,
    pub dataset_version: DatasetVersion,
}

impl TryFrom<pb::EvalSnapshot> for EvalSnapshot {
    type Error = ApiError;
    fn try_from(s: pb::EvalSnapshot) -> Result<Self, ApiError> {
        Ok(Self {
            eval: s.eval.ok_or_else(ApiError::internal)?.into(),
            eval_version: s.eval_version.ok_or_else(ApiError::internal)?.try_into()?,
            dataset_name: s.dataset_name,
            dataset_version: s.dataset_version.ok_or_else(ApiError::internal)?.into(),
        })
    }
}

// ---------- runs ----------

fn ts_opt(ms: i64) -> Option<DateTime<Utc>> {
    (ms > 0).then(|| ts(ms))
}

#[derive(Deserialize, TS)]
#[serde(deny_unknown_fields)]
pub struct CreateRun {
    pub eval_id: String,
    /// Omit for the latest version.
    #[ts(optional)]
    pub eval_version: Option<u32>,
    /// Provider model ids to run the eval against (1 to 10).
    pub model_ids: Vec<String>,
    /// Omit for the default (1024).
    #[ts(optional)]
    pub max_output_tokens: Option<u32>,
}

impl CreateRun {
    pub fn into_proto(self, caller: Option<pb::Caller>) -> opb::CreateRunRequest {
        opb::CreateRunRequest {
            caller,
            eval_id: self.eval_id,
            eval_version: self.eval_version.unwrap_or(0),
            provider_model_ids: self.model_ids,
            max_output_tokens: self.max_output_tokens.unwrap_or(0),
        }
    }
}

#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq, TS)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Pending,
    Expanding,
    Running,
    /// Cancellation requested; results already on their way may still count.
    Cancelling,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    fn from_proto(v: i32) -> Option<Self> {
        match opb::RunStatus::try_from(v).ok()? {
            opb::RunStatus::Pending => Some(Self::Pending),
            opb::RunStatus::Expanding => Some(Self::Expanding),
            opb::RunStatus::Running => Some(Self::Running),
            opb::RunStatus::Cancelling => Some(Self::Cancelling),
            opb::RunStatus::Completed => Some(Self::Completed),
            opb::RunStatus::Failed => Some(Self::Failed),
            opb::RunStatus::Cancelled => Some(Self::Cancelled),
            opb::RunStatus::Unspecified => None,
        }
    }
}

#[derive(Serialize, TS)]
pub struct Run {
    pub id: String,
    pub owner_id: String,
    pub eval_id: String,
    pub eval_name: String,
    pub eval_version: u32,
    pub dataset_version_id: String,
    pub dataset_name: String,
    pub status: RunStatus,
    pub sample_count: u32,
    pub model_count: u32,
    pub total_tasks: u32,
    pub succeeded: u32,
    pub failed: u32,
    /// Tasks that never ran because the run was cancelled.
    pub cancelled: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub failure_reason: Option<String>,
    /// The run this one re-ran the errors of.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub retry_of: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

impl TryFrom<opb::Run> for Run {
    type Error = ApiError;
    fn try_from(r: opb::Run) -> Result<Self, ApiError> {
        Ok(Self {
            status: RunStatus::from_proto(r.status).ok_or_else(ApiError::internal)?,
            id: r.id,
            owner_id: r.owner_id,
            eval_id: r.eval_id,
            eval_name: r.eval_name,
            eval_version: r.eval_version,
            dataset_version_id: r.dataset_version_id,
            dataset_name: r.dataset_name,
            sample_count: r.sample_count,
            model_count: r.model_count,
            total_tasks: r.total_tasks,
            succeeded: r.succeeded,
            failed: r.failed,
            cancelled: r.cancelled,
            failure_reason: (!r.failure_reason.is_empty()).then_some(r.failure_reason),
            retry_of: (!r.retry_of.is_empty()).then_some(r.retry_of),
            created_at: ts(r.created_at_ms),
            started_at: ts_opt(r.started_at_ms),
            finished_at: ts_opt(r.finished_at_ms),
        })
    }
}

#[derive(Serialize, TS)]
pub struct RunModel {
    pub provider_model_id: String,
    pub provider: Provider,
    pub model_name: String,
    pub display_name: String,
    pub total: u32,
    pub succeeded: u32,
    pub failed: u32,
}

#[derive(Serialize, TS)]
pub struct RunDetail {
    #[serde(flatten)]
    pub run: Run,
    pub models: Vec<RunModel>,
}

impl TryFrom<opb::RunDetail> for RunDetail {
    type Error = ApiError;
    fn try_from(d: opb::RunDetail) -> Result<Self, ApiError> {
        let models = d
            .models
            .into_iter()
            .map(|m| {
                Ok(RunModel {
                    provider: Provider::from_proto(m.provider).ok_or_else(ApiError::internal)?,
                    provider_model_id: m.provider_model_id,
                    model_name: m.model_name,
                    display_name: m.display_name,
                    total: m.total,
                    succeeded: m.succeeded,
                    failed: m.failed,
                })
            })
            .collect::<Result<_, ApiError>>()?;
        Ok(Self { run: d.run.ok_or_else(ApiError::internal)?.try_into()?, models })
    }
}

// ---------- results and live progress ----------

/// `passed + failed` were scored; `errored` never got an answer to score.
#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq, Default, TS)]
pub struct Counts {
    pub total: u32,
    pub done: u32,
    pub passed: u32,
    pub failed: u32,
    pub errored: u32,
}

impl From<Option<rpb::Counts>> for Counts {
    fn from(c: Option<rpb::Counts>) -> Self {
        let c = c.unwrap_or_default();
        Counts { total: c.total, done: c.done, passed: c.passed, failed: c.failed, errored: c.errored }
    }
}

#[derive(Serialize, Debug, Clone, Copy, PartialEq, Eq, TS)]
#[serde(rename_all = "lowercase")]
pub enum ProgressState {
    Running,
    Completed,
    Failed,
    /// Stopped early: `counts.total - counts.done` tasks never ran.
    Cancelled,
}

impl ProgressState {
    pub fn is_final(self) -> bool {
        self != ProgressState::Running
    }
}

#[derive(Serialize, Debug, Clone, TS)]
pub struct ModelProgress {
    pub provider_model_id: String,
    pub display_name: String,
    pub counts: Counts,
}

/// One live-progress snapshot: the body of each SSE `progress` event.
#[derive(Serialize, Debug, Clone, TS)]
pub struct RunProgress {
    pub run_id: String,
    pub state: ProgressState,
    pub counts: Counts,
    pub models: Vec<ModelProgress>,
    pub throughput_per_sec: f64,
    /// Estimated time left; absent when unknown or when the run is over.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub eta_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub failure_reason: Option<String>,
    pub updated_at: DateTime<Utc>,
}

impl From<rpb::RunProgress> for RunProgress {
    fn from(p: rpb::RunProgress) -> Self {
        let state = match rpb::RunState::try_from(p.state) {
            Ok(rpb::RunState::Completed) => ProgressState::Completed,
            Ok(rpb::RunState::Failed) => ProgressState::Failed,
            Ok(rpb::RunState::Cancelled) => ProgressState::Cancelled,
            _ => ProgressState::Running,
        };
        RunProgress {
            run_id: p.run_id,
            state,
            counts: p.counts.into(),
            models: p
                .models
                .into_iter()
                .map(|m| ModelProgress {
                    provider_model_id: m.provider_model_id,
                    display_name: m.display_name,
                    counts: m.counts.into(),
                })
                .collect(),
            throughput_per_sec: p.throughput_per_sec,
            eta_seconds: p.eta_ms.map(|ms| ms.div_ceil(1000)),
            failure_reason: (!p.failure_reason.is_empty()).then_some(p.failure_reason),
            updated_at: ts(p.updated_at_ms),
        }
    }
}

impl RunProgress {
    /// The Results service hasn't heard of the run yet (it was created a
    /// moment ago): a snapshot from what the Orchestrator knows.
    pub fn pending(detail: &opb::RunDetail) -> Self {
        let run = detail.run.clone().unwrap_or_default();
        let state = match opb::RunStatus::try_from(run.status) {
            Ok(opb::RunStatus::Completed) => ProgressState::Completed,
            Ok(opb::RunStatus::Failed) => ProgressState::Failed,
            Ok(opb::RunStatus::Cancelled) => ProgressState::Cancelled,
            _ => ProgressState::Running,
        };
        let counts = |total: u32| Counts { total, ..Counts::default() };
        RunProgress {
            run_id: run.id,
            state,
            counts: counts(run.total_tasks),
            models: detail
                .models
                .iter()
                .map(|m| ModelProgress {
                    provider_model_id: m.provider_model_id.clone(),
                    display_name: m.display_name.clone(),
                    counts: counts(m.total),
                })
                .collect(),
            throughput_per_sec: 0.0,
            eta_seconds: None,
            failure_reason: (!run.failure_reason.is_empty()).then_some(run.failure_reason),
            updated_at: Utc::now(),
        }
    }

    /// Whether `self` should replace `seen` on a viewer's screen. Snapshots
    /// can arrive out of order (a fresh fetch racing a published one), and
    /// counts never go down, so an older snapshot is recognisable.
    pub fn supersedes(&self, seen: &RunProgress) -> bool {
        !seen.state.is_final()
            && (self.state.is_final()
                || self.counts.done > seen.counts.done
                || self.counts.total > seen.counts.total)
    }
}

#[derive(Serialize, TS)]
pub struct ErrorCount {
    pub kind: String,
    pub count: u32,
}

fn usd(micros: u64) -> f64 {
    micros as f64 / 1_000_000.0
}

#[derive(Serialize, TS)]
pub struct ModelSummary {
    pub provider_model_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub provider: Option<Provider>,
    pub model_name: String,
    pub display_name: String,
    pub counts: Counts,
    /// passed / (passed + failed): errors are excluded and counted separately.
    pub pass_rate: Option<f64>,
    pub mean_score: Option<f64>,
    pub latency_p50_ms: Option<u32>,
    pub latency_p95_ms: Option<u32>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// This model's own calls; the judge's grading is in `judge_cost_usd`.
    pub cost_micros: u64,
    pub cost_usd: f64,
    /// What the LLM judge cost grading this model's answers.
    pub judge_cost_micros: u64,
    pub judge_cost_usd: f64,
    pub errors: Vec<ErrorCount>,
}

#[derive(Serialize, TS)]
pub struct JudgeSummary {
    pub display_name: String,
    pub cost_micros: u64,
    pub cost_usd: f64,
}

#[derive(Serialize, TS)]
pub struct RunSummary {
    pub progress: RunProgress,
    pub models: Vec<ModelSummary>,
    /// Everything the run cost: its models and its judge.
    pub cost_micros: u64,
    pub cost_usd: f64,
    /// Set for runs scored by an LLM judge.
    pub judge: Option<JudgeSummary>,
}

impl From<rpb::RunSummary> for RunSummary {
    fn from(s: rpb::RunSummary) -> Self {
        RunSummary {
            progress: s.progress.unwrap_or_default().into(),
            models: s
                .models
                .into_iter()
                .map(|m| ModelSummary {
                    provider_model_id: m.provider_model_id,
                    provider: Provider::from_proto(m.provider),
                    model_name: m.model_name,
                    display_name: m.display_name,
                    counts: m.counts.into(),
                    pass_rate: m.pass_rate,
                    mean_score: m.mean_score,
                    latency_p50_ms: m.latency_p50_ms,
                    latency_p95_ms: m.latency_p95_ms,
                    input_tokens: m.input_tokens,
                    output_tokens: m.output_tokens,
                    cost_micros: m.cost_micros,
                    cost_usd: usd(m.cost_micros),
                    judge_cost_micros: m.judge_cost_micros,
                    judge_cost_usd: usd(m.judge_cost_micros),
                    errors: m
                        .errors
                        .into_iter()
                        .map(|e| ErrorCount { kind: e.kind, count: e.count })
                        .collect(),
                })
                .collect(),
            cost_micros: s.cost_micros,
            cost_usd: usd(s.cost_micros),
            judge: (!s.judge_display_name.is_empty()).then(|| JudgeSummary {
                display_name: s.judge_display_name,
                cost_micros: s.judge_cost_micros,
                cost_usd: usd(s.judge_cost_micros),
            }),
        }
    }
}

impl RunSummary {
    pub fn pending(detail: &opb::RunDetail) -> Self {
        RunSummary {
            progress: RunProgress::pending(detail),
            models: Vec::new(),
            cost_micros: 0,
            cost_usd: 0.0,
            judge: None,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, TS)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    Passed,
    Failed,
    Errored,
}

impl Outcome {
    pub fn to_filter(self) -> rpb::OutcomeFilter {
        match self {
            Outcome::Passed => rpb::OutcomeFilter::Passed,
            Outcome::Failed => rpb::OutcomeFilter::Failed,
            Outcome::Errored => rpb::OutcomeFilter::Errored,
        }
    }
}

#[derive(Serialize, TS)]
pub struct TaskError {
    pub kind: String,
    pub message: String,
}

#[derive(Serialize, TS)]
pub struct TaskResult {
    pub task_id: String,
    pub provider_model_id: String,
    pub sample_id: String,
    pub sample_ordinal: u32,
    /// Exactly what the model was sent (the rendered template).
    pub prompt: String,
    pub expected: Option<String>,
    pub outcome: Outcome,
    pub output: Option<String>,
    pub score: Option<f64>,
    /// Absent when the scorer had nothing to add.
    #[serde(skip_serializing_if = "String::is_empty")]
    #[ts(as = "Option<String>", optional)]
    pub score_detail: String,
    pub latency_ms: Option<u32>,
    pub input_tokens: u32,
    pub output_tokens: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub error: Option<TaskError>,
    pub attempt: u32,
    pub worker_id: String,
    pub finished_at: Option<DateTime<Utc>>,
}

impl From<rpb::TaskResult> for TaskResult {
    fn from(r: rpb::TaskResult) -> Self {
        let outcome = match rpb::Outcome::try_from(r.outcome) {
            Ok(rpb::Outcome::Passed) => Outcome::Passed,
            Ok(rpb::Outcome::Failed) => Outcome::Failed,
            _ => Outcome::Errored,
        };
        TaskResult {
            error: (outcome == Outcome::Errored)
                .then_some(TaskError { kind: r.error_kind, message: r.error_message }),
            task_id: r.task_id,
            provider_model_id: r.provider_model_id,
            sample_id: r.sample_id,
            sample_ordinal: r.sample_ordinal,
            prompt: r.prompt,
            expected: r.expected,
            outcome,
            output: r.output,
            score: r.score,
            score_detail: r.score_detail,
            latency_ms: r.latency_ms,
            input_tokens: r.input_tokens,
            output_tokens: r.output_tokens,
            attempt: r.attempt,
            worker_id: r.worker_id,
            finished_at: ts_opt(r.finished_at_ms),
        }
    }
}

// ---------- comparing two runs ----------

/// How a sample's outcome changed from the base run to the candidate.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, TS)]
#[serde(rename_all = "lowercase")]
pub enum Change {
    /// Passed, then failed.
    Regressed,
    /// Failed, then passed.
    Improved,
    /// Errored in either run: no pair of scores to compare.
    Errored,
    /// Passed both times or failed both times (the score may still differ).
    Unchanged,
}

impl Change {
    pub fn to_proto(self) -> rpb::Change {
        match self {
            Change::Regressed => rpb::Change::Regressed,
            Change::Improved => rpb::Change::Improved,
            Change::Errored => rpb::Change::Errored,
            Change::Unchanged => rpb::Change::Unchanged,
        }
    }

    fn from_proto(c: i32) -> Self {
        match rpb::Change::try_from(c) {
            Ok(rpb::Change::Regressed) => Change::Regressed,
            Ok(rpb::Change::Improved) => Change::Improved,
            Ok(rpb::Change::Errored) => Change::Errored,
            _ => Change::Unchanged,
        }
    }
}

/// One model of the base run against one of the candidate run, over the
/// samples both runs have a result for.
#[derive(Serialize, Debug, TS)]
pub struct PairComparison {
    pub base_model_id: String,
    pub base_display_name: String,
    pub candidate_model_id: String,
    pub candidate_display_name: String,
    /// `regressed + improved + errored + unchanged`.
    pub compared: u32,
    pub regressed: u32,
    pub improved: u32,
    pub errored: u32,
    pub unchanged: u32,
    /// Samples with a result in one run only (a re-run of errors, or a run
    /// still going).
    pub only_in_base: u32,
    pub only_in_candidate: u32,
    /// Over the compared samples each run scored.
    pub base_pass_rate: Option<f64>,
    pub candidate_pass_rate: Option<f64>,
    /// Mean of `candidate - base` score over samples scored in both.
    pub mean_score_delta: Option<f64>,
}

impl From<rpb::PairComparison> for PairComparison {
    fn from(p: rpb::PairComparison) -> Self {
        Self {
            base_model_id: p.base_model_id,
            base_display_name: p.base_display_name,
            candidate_model_id: p.candidate_model_id,
            candidate_display_name: p.candidate_display_name,
            compared: p.compared,
            regressed: p.regressed,
            improved: p.improved,
            errored: p.errored,
            unchanged: p.unchanged,
            only_in_base: p.only_in_base,
            only_in_candidate: p.only_in_candidate,
            base_pass_rate: p.base_pass_rate,
            candidate_pass_rate: p.candidate_pass_rate,
            mean_score_delta: p.mean_score_delta,
        }
    }
}

/// Two runs of the same dataset version, side by side.
#[derive(Serialize, TS)]
pub struct RunComparison {
    pub base: Run,
    pub candidate: Run,
    /// Each run's models, for pairing others by hand.
    pub base_models: Vec<ModelProgress>,
    pub candidate_models: Vec<ModelProgress>,
    /// The pairs asked for, or every model both runs share.
    pub pairs: Vec<PairComparison>,
}

impl RunComparison {
    pub fn new(base: Run, candidate: Run, c: Option<rpb::RunComparison>) -> Self {
        let c = c.unwrap_or_default();
        let models = |m: Vec<rpb::ModelProgress>| -> Vec<ModelProgress> {
            m.into_iter()
                .map(|m| ModelProgress {
                    provider_model_id: m.provider_model_id,
                    display_name: m.display_name,
                    counts: m.counts.into(),
                })
                .collect()
        };
        Self {
            base,
            candidate,
            base_models: models(c.base_models),
            candidate_models: models(c.candidate_models),
            pairs: c.pairs.into_iter().map(Into::into).collect(),
        }
    }
}

/// One sample in both runs.
#[derive(Serialize, TS)]
pub struct ComparedSample {
    pub sample_id: String,
    pub sample_ordinal: u32,
    pub change: Change,
    /// `candidate - base` score; absent unless both were scored.
    pub score_delta: Option<f64>,
    pub base: TaskResult,
    pub candidate: TaskResult,
}

impl TryFrom<rpb::ComparedSample> for ComparedSample {
    type Error = ApiError;
    fn try_from(s: rpb::ComparedSample) -> Result<Self, ApiError> {
        Ok(Self {
            change: Change::from_proto(s.change),
            sample_id: s.sample_id,
            sample_ordinal: s.sample_ordinal,
            score_delta: s.score_delta,
            base: s.base.ok_or_else(ApiError::internal)?.into(),
            candidate: s.candidate.ok_or_else(ApiError::internal)?.into(),
        })
    }
}
