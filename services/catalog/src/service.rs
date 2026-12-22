//! The `CatalogService` gRPC handlers: validate input, enforce ownership,
//! call the repositories, convert rows to protobuf.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use prill_common::{cursor, id};
use prill_proto::catalog::v1 as pb;
use prill_proto::catalog::v1::catalog_service_server::CatalogService;
use sqlx::PgPool;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use crate::config::Limits;
use crate::convert;
use crate::domain::model::{Caller, Provider, Role, ScorerType};
use crate::domain::{dataset_file, eval_spec, password, text};
use crate::error::{CatalogError, Result, on_unique_violation};
use crate::limits::LimitMirror;
use crate::repo::provider_models::{NewProviderModel, ProviderModelPatch};
use crate::repo::{datasets, evals, provider_models, users};
use crate::storage::DatasetStore;

#[derive(Clone)]
pub struct CatalogGrpc {
    pool: PgPool,
    store: DatasetStore,
    max_upload_bytes: usize,
    mirror: Arc<LimitMirror>,
    limits: Limits,
}

impl CatalogGrpc {
    pub fn new(pool: PgPool, store: DatasetStore, max_upload_bytes: usize) -> Self {
        Self { pool, store, max_upload_bytes, mirror: Arc::default(), limits: Limits::default() }
    }

    /// Mirrors rate limits to Redis as admins change them.
    pub fn with_limit_mirror(mut self, mirror: Arc<LimitMirror>) -> Self {
        self.mirror = mirror;
        self
    }

    /// Caps on members' storage, and the rules for guests.
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
}

type GrpcResult<T> = std::result::Result<Response<T>, Status>;

fn ok<T>(r: Result<T>) -> GrpcResult<T> {
    r.map(Response::new).map_err(Status::from)
}

fn positive_i32(field: &str, v: u32) -> Result<i32> {
    match i32::try_from(v) {
        Ok(n) if n > 0 => Ok(n),
        _ => Err(CatalogError::invalid(format!("{field} must be between 1 and {}", i32::MAX))),
    }
}

fn non_negative_i64(field: &str, v: u64) -> Result<i64> {
    i64::try_from(v).map_err(|_| CatalogError::invalid(format!("{field} is too large")))
}

/// Splits a `limit + 1` result into a page and the cursor for the next one.
fn paginate<T>(mut rows: Vec<T>, limit: i64, key: impl Fn(&T) -> String) -> (Vec<T>, String) {
    let has_more = rows.len() as i64 > limit;
    rows.truncate(limit as usize);
    let next = if has_more {
        rows.last().map(|r| cursor::encode(&key(r))).unwrap_or_default()
    } else {
        String::new()
    };
    (rows, next)
}

fn page_args(page: Option<pb::PageRequest>) -> Result<(i64, Option<String>)> {
    let page = page.unwrap_or_default();
    let limit = i64::from(cursor::page_limit(page.limit));
    let after = if page.cursor.is_empty() { None } else { Some(cursor::decode(&page.cursor)?) };
    Ok((limit, after))
}

// ---------------- users ----------------

impl CatalogGrpc {
    async fn create_user(&self, req: pb::CreateUserRequest) -> Result<pb::User> {
        if req.role == pb::Role::Admin as i32 {
            return Err(CatalogError::PermissionDenied("admin accounts are provisioned by configuration"));
        }
        let email = text::email(&req.email)?;
        password::validate(&req.password)?;
        let hash = password::hash(req.password).await?;
        let row = users::insert(&self.pool, id::new_id(), &email, &hash, Role::Member.as_str())
            .await
            .map_err(|e| on_unique_violation(e, "an account with this email already exists"))?;
        convert::user(&row)
    }

    async fn verify_credentials(&self, req: pb::VerifyCredentialsRequest) -> Result<pb::User> {
        let email = req.email.trim().to_lowercase();
        let user = users::find_by_email(&self.pool, &email).await?;
        let stored = user.as_ref().and_then(|u| u.password_hash.clone());
        if !password::verify(req.password, stored).await? {
            return Err(CatalogError::InvalidCredentials);
        }
        convert::user(&user.expect("verify only succeeds for existing users"))
    }

    /// Opens an account for a visitor who hasn't signed up. It has no
    /// password: the session the BFF issues is the only way in.
    async fn create_guest(&self) -> Result<pb::User> {
        if let Some(max) = self.limits.max_guests
            && users::live_guests(&self.pool).await? >= i64::from(max)
        {
            tracing::warn!(max, "guest refused: the demo is full");
            return Err(CatalogError::FailedPrecondition(
                "the demo is full right now; please try again in a little while",
            ));
        }
        let id = id::new_id();
        // `.invalid` is reserved, so this is never anyone's address.
        let tail = id.simple().to_string().split_off(20);
        let row = users::insert_guest(
            &self.pool,
            id,
            &format!("guest-{tail}@guest.invalid"),
            chrono::Utc::now() + self.limits.guest_ttl,
        )
        .await?;
        tracing::info!(user_id = %id, "guest created");
        convert::user(&row)
    }

    async fn get_user(&self, req: pb::GetUserRequest) -> Result<pb::User> {
        let id = id::parse_id("id", &req.id)?;
        let row = users::find_by_id(&self.pool, id).await?.ok_or(CatalogError::NotFound("user"))?;
        convert::user(&row)
    }
}

// ---------------- provider models ----------------

impl CatalogGrpc {
    async fn create_provider_model(&self, req: pb::CreateProviderModelRequest) -> Result<pb::ProviderModel> {
        Caller::from_proto(req.caller)?.require_admin()?;
        let provider = Provider::from_proto(req.provider)?;
        let model_name = text::name("model_name", &req.model_name)?;
        let display_name = if req.display_name.trim().is_empty() {
            model_name.clone()
        } else {
            text::name("display_name", &req.display_name)?
        };
        let row = provider_models::insert(
            &self.pool,
            NewProviderModel {
                id: id::new_id(),
                provider: provider.as_str(),
                model_name: &model_name,
                display_name: &display_name,
                rpm_limit: positive_i32("rpm_limit", req.rpm_limit)?,
                tpm_limit: positive_i32("tpm_limit", req.tpm_limit)?,
                price_in_micros_per_mtok: non_negative_i64(
                    "price_in_micros_per_mtok",
                    req.price_in_micros_per_mtok,
                )?,
                price_out_micros_per_mtok: non_negative_i64(
                    "price_out_micros_per_mtok",
                    req.price_out_micros_per_mtok,
                )?,
            },
        )
        .await
        .map_err(|e| on_unique_violation(e, "this provider model already exists"))?;
        self.mirror.write(&row).await;
        convert::provider_model(&row)
    }

    async fn update_provider_model(&self, req: pb::UpdateProviderModelRequest) -> Result<pb::ProviderModel> {
        Caller::from_proto(req.caller)?.require_admin()?;
        let id = id::parse_id("id", &req.id)?;
        let patch = ProviderModelPatch {
            display_name: req.display_name.as_deref().map(|n| text::name("display_name", n)).transpose()?,
            rpm_limit: req.rpm_limit.map(|v| positive_i32("rpm_limit", v)).transpose()?,
            tpm_limit: req.tpm_limit.map(|v| positive_i32("tpm_limit", v)).transpose()?,
            price_in_micros_per_mtok: req
                .price_in_micros_per_mtok
                .map(|v| non_negative_i64("price_in_micros_per_mtok", v))
                .transpose()?,
            price_out_micros_per_mtok: req
                .price_out_micros_per_mtok
                .map(|v| non_negative_i64("price_out_micros_per_mtok", v))
                .transpose()?,
            enabled: req.enabled,
        };
        let row = provider_models::update(&self.pool, id, patch)
            .await?
            .ok_or(CatalogError::NotFound("provider model"))?;
        self.mirror.write(&row).await;
        convert::provider_model(&row)
    }

    async fn get_provider_model(&self, req: pb::GetProviderModelRequest) -> Result<pb::ProviderModel> {
        let id = id::parse_id("id", &req.id)?;
        let row =
            provider_models::get(&self.pool, id).await?.ok_or(CatalogError::NotFound("provider model"))?;
        convert::provider_model(&row)
    }

    async fn list_provider_models(
        &self,
        req: pb::ListProviderModelsRequest,
    ) -> Result<pb::ListProviderModelsResponse> {
        let rows = provider_models::list(&self.pool, req.include_disabled).await?;
        Ok(pb::ListProviderModelsResponse {
            models: rows.iter().map(convert::provider_model).collect::<Result<_>>()?,
        })
    }
}

// ---------------- datasets ----------------

/// Where an upload goes, resolved and access-checked before any bytes are read.
enum UploadTarget {
    New { dataset_id: Uuid, name: String, description: String },
    Existing { dataset_id: Uuid },
}

impl CatalogGrpc {
    async fn upload_dataset(
        &self,
        mut stream: Streaming<pb::UploadDatasetRequest>,
    ) -> Result<pb::DatasetVersion> {
        use pb::upload_dataset_request::Payload;
        use pb::upload_header::Target;

        let header = match stream.message().await.map_err(stream_err)? {
            Some(pb::UploadDatasetRequest { payload: Some(Payload::Header(h)) }) => h,
            _ => return Err(CatalogError::invalid("the first upload message must be a header")),
        };
        let caller = Caller::from_proto(header.caller)?;

        // Fail fast on name clashes and ownership before accepting the body.
        let target = match header.target {
            Some(Target::NewDatasetName(name)) => {
                let name = text::name("name", &name)?;
                if datasets::name_taken(&self.pool, caller.user_id, &name).await? {
                    return Err(CatalogError::AlreadyExists(format!(
                        "you already have a dataset named \"{name}\""
                    )));
                }
                UploadTarget::New {
                    dataset_id: id::new_id(),
                    name,
                    description: text::description(&header.description)?,
                }
            }
            Some(Target::DatasetId(raw)) => {
                let dataset_id = id::parse_id("dataset_id", &raw)?;
                datasets::get(&self.pool, dataset_id, caller.owner_filter())
                    .await?
                    .ok_or(CatalogError::NotFound("dataset"))?;
                UploadTarget::Existing { dataset_id }
            }
            None => return Err(CatalogError::invalid("upload header needs new_dataset_name or dataset_id")),
        };

        // Refuse a file that can't fit before reading (much of) it. The
        // commit checks again, for uploads racing each other.
        let room = match self.storage_limit(&caller) {
            Some(limit) => {
                let used = datasets::stored_bytes(&self.pool, caller.user_id).await?.unsigned_abs();
                Some((limit, used))
            }
            None => None,
        };
        let body = self.read_body(&mut stream, room).await?;

        // Parsing a large file is CPU-bound: keep it off the async workers.
        let parse_input = body.clone();
        let parsed = tokio::task::spawn_blocking(move || dataset_file::parse(&parse_input))
            .await
            .map_err(|e| CatalogError::Internal(format!("parse task failed: {e}")))??;

        let dataset_id = match &target {
            UploadTarget::New { dataset_id, .. } | UploadTarget::Existing { dataset_id } => *dataset_id,
        };
        let version_id = id::new_id();
        let blob_key = DatasetStore::key_for(dataset_id, version_id);

        // Blob first, then the database. If the DB transaction fails we delete
        // the blob; if that also fails we leave an unreferenced object, never a
        // version row pointing at a missing file.
        self.store.put(&blob_key, body).await?;
        let committed = self.commit_version(&caller, target, version_id, &blob_key, &parsed).await;
        if committed.is_err() {
            self.store.delete_quietly(&blob_key).await;
        }
        let row = committed?;
        tracing::info!(
            dataset_id = %row.dataset_id, version = row.version, samples = row.sample_count,
            "dataset version committed"
        );
        Ok(convert::dataset_version(&row))
    }

    fn storage_limit(&self, caller: &Caller) -> Option<u64> {
        self.limits.storage_bytes_per_user.filter(|_| !caller.is_admin())
    }

    /// `storage`: the caller's limit and what they already use of it.
    async fn read_body(
        &self,
        stream: &mut Streaming<pb::UploadDatasetRequest>,
        storage: Option<(u64, u64)>,
    ) -> Result<Bytes> {
        use pb::upload_dataset_request::Payload;

        let mut buf = BytesMut::new();
        let mut finish = None;
        while let Some(msg) = stream.message().await.map_err(stream_err)? {
            match msg.payload {
                Some(Payload::Chunk(chunk)) => {
                    if finish.is_some() {
                        return Err(CatalogError::invalid("received data after the finish message"));
                    }
                    if buf.len() + chunk.len() > self.max_upload_bytes {
                        return Err(CatalogError::PayloadTooLarge { limit: self.max_upload_bytes });
                    }
                    if let Some((limit, used)) = storage
                        && used + (buf.len() + chunk.len()) as u64 > limit
                    {
                        return Err(CatalogError::StorageFull { limit, used });
                    }
                    buf.extend_from_slice(&chunk);
                }
                Some(Payload::Finish(f)) => finish = Some(f),
                Some(Payload::Header(_)) => return Err(CatalogError::invalid("only one header is allowed")),
                None => return Err(CatalogError::invalid("empty upload message")),
            }
        }
        let finish = finish.ok_or_else(|| CatalogError::invalid("upload ended without a finish message"))?;
        if finish.total_bytes != buf.len() as u64 {
            return Err(CatalogError::invalid(format!(
                "upload truncated: client sent {} bytes, server received {}",
                finish.total_bytes,
                buf.len()
            )));
        }
        Ok(buf.freeze())
    }

    async fn commit_version(
        &self,
        caller: &Caller,
        target: UploadTarget,
        version_id: Uuid,
        blob_key: &str,
        parsed: &dataset_file::ParsedDataset,
    ) -> Result<datasets::DatasetVersionRow> {
        let mut tx = self.pool.begin().await?;
        if let Some(limit) = self.storage_limit(caller) {
            users::lock(&mut *tx, caller.user_id).await?;
            let used = datasets::stored_bytes(&mut *tx, caller.user_id).await?.unsigned_abs();
            if used + parsed.size_bytes.unsigned_abs() > limit {
                return Err(CatalogError::StorageFull { limit, used });
            }
        }
        let (dataset_id, version) = match target {
            UploadTarget::New { dataset_id, name, description } => {
                datasets::insert_dataset(&mut *tx, dataset_id, caller.user_id, &name, &description)
                    .await
                    .map_err(|e| {
                        on_unique_violation(e, format!("you already have a dataset named \"{name}\""))
                    })?;
                (dataset_id, 1)
            }
            UploadTarget::Existing { dataset_id } => {
                (dataset_id, datasets::bump_latest_version(&mut tx, dataset_id).await?)
            }
        };
        let row = datasets::insert_version(
            &mut *tx,
            datasets::NewVersion {
                id: version_id,
                dataset_id,
                blob_key,
                sha256: &parsed.sha256,
                size_bytes: parsed.size_bytes,
                sample_count: i32::try_from(parsed.samples.len()).expect("bounded by MAX_SAMPLES"),
            },
            version,
        )
        .await?;
        datasets::insert_samples(&mut tx, version_id, &parsed.samples).await?;
        tx.commit().await?;
        Ok(row)
    }

    async fn get_dataset(&self, req: pb::GetDatasetRequest) -> Result<pb::DatasetDetail> {
        let caller = Caller::from_proto(req.caller)?;
        let id = id::parse_id("id", &req.id)?;
        let ds = datasets::get(&self.pool, id, caller.owner_filter())
            .await?
            .ok_or(CatalogError::NotFound("dataset"))?;
        let versions = datasets::list_versions(&self.pool, id).await?;
        Ok(pb::DatasetDetail {
            dataset: Some(convert::dataset(&ds)),
            versions: versions.iter().map(convert::dataset_version).collect(),
        })
    }

    async fn list_datasets(&self, req: pb::ListDatasetsRequest) -> Result<pb::ListDatasetsResponse> {
        let caller = Caller::from_proto(req.caller)?;
        let (limit, after) = page_args(req.page)?;
        let after = after.map(|a| id::parse_id("cursor", &a)).transpose()?;
        let rows = datasets::list(&self.pool, caller.owner_filter(), after, limit).await?;
        let (rows, next_cursor) = paginate(rows, limit, |r| r.id.to_string());
        Ok(pb::ListDatasetsResponse { datasets: rows.iter().map(convert::dataset).collect(), next_cursor })
    }

    async fn list_samples(&self, req: pb::ListSamplesRequest) -> Result<pb::ListSamplesResponse> {
        let caller = Caller::from_proto(req.caller)?;
        let version_id = id::parse_id("dataset_version_id", &req.dataset_version_id)?;
        datasets::get_version(&self.pool, version_id, caller.owner_filter())
            .await?
            .ok_or(CatalogError::NotFound("dataset version"))?;
        let (limit, after) = page_args(req.page)?;
        let after = after
            .map(|a| a.parse::<i32>().map_err(|_| CatalogError::invalid("invalid pagination cursor")))
            .transpose()?;
        let rows = datasets::list_samples(&self.pool, version_id, after, limit).await?;
        let (rows, next_cursor) = paginate(rows, limit, |r| r.ordinal.to_string());
        Ok(pb::ListSamplesResponse { samples: rows.iter().map(convert::sample).collect(), next_cursor })
    }
}

// ---------------- evals ----------------

/// An eval spec that passed every check, ready to insert.
struct CheckedSpec {
    dataset_version_id: Uuid,
    prompt_template: String,
    scorer_type: ScorerType,
    scorer_config: serde_json::Value,
}

impl CatalogGrpc {
    async fn check_spec(&self, caller: &Caller, spec: Option<pb::EvalSpec>) -> Result<CheckedSpec> {
        let spec = spec.ok_or_else(|| CatalogError::invalid("spec is required"))?;
        eval_spec::validate_template(&spec.prompt_template)?;
        let scorer_type = ScorerType::from_proto(spec.scorer_type)?;
        let scorer = eval_spec::validate_scorer(scorer_type, &spec.scorer_config_json)?;

        let dataset_version_id = id::parse_id("dataset_version_id", &spec.dataset_version_id)?;
        let dataset = datasets::get_version(&self.pool, dataset_version_id, caller.owner_filter())
            .await?
            .ok_or(CatalogError::NotFound("dataset version"))?;
        // An admin can see a guest's dataset, but it won't outlive the guest.
        if dataset.owner_id != caller.user_id && users::is_guest(&self.pool, dataset.owner_id).await? {
            return Err(CatalogError::FailedPrecondition(
                "this dataset belongs to a guest and will be deleted; upload a copy to use it",
            ));
        }

        if scorer.requires_expected {
            let missing = datasets::count_missing_expected(&self.pool, dataset_version_id).await?;
            if missing > 0 {
                return Err(CatalogError::invalid(format!(
                    "{} scorer needs \"expected\" on every sample; {missing} samples have none",
                    scorer_type.as_str()
                )));
            }
        }
        if let Some(judge) = scorer.judge_model_id {
            match provider_models::get(&self.pool, judge).await? {
                Some(m) if m.enabled => {}
                Some(_) => return Err(CatalogError::invalid("the judge model is disabled")),
                None => return Err(CatalogError::NotFound("judge provider model")),
            }
        }
        Ok(CheckedSpec {
            dataset_version_id,
            prompt_template: spec.prompt_template,
            scorer_type,
            scorer_config: scorer.config,
        })
    }

    async fn create_eval(&self, req: pb::CreateEvalRequest) -> Result<pb::EvalVersion> {
        let caller = Caller::from_proto(req.caller)?;
        let name = text::name("name", &req.name)?;
        let description = text::description(&req.description)?;
        let spec = self.check_spec(&caller, req.spec).await?;

        let mut tx = self.pool.begin().await?;
        let eval_id = id::new_id();
        evals::insert_eval(&mut *tx, eval_id, caller.user_id, &name, &description)
            .await
            .map_err(|e| on_unique_violation(e, format!("you already have an eval named \"{name}\"")))?;
        let row = insert_eval_version(&mut tx, eval_id, 1, &spec).await?;
        tx.commit().await?;
        convert::eval_version(&row)
    }

    async fn create_eval_version(&self, req: pb::CreateEvalVersionRequest) -> Result<pb::EvalVersion> {
        let caller = Caller::from_proto(req.caller)?;
        let eval_id = id::parse_id("eval_id", &req.eval_id)?;
        let spec = self.check_spec(&caller, req.spec).await?;

        let mut tx = self.pool.begin().await?;
        let version = evals::bump_latest_version(&mut tx, eval_id, caller.owner_filter())
            .await?
            .ok_or(CatalogError::NotFound("eval"))?;
        let row = insert_eval_version(&mut tx, eval_id, version, &spec).await?;
        tx.commit().await?;
        convert::eval_version(&row)
    }

    async fn get_eval(&self, req: pb::GetEvalRequest) -> Result<pb::EvalDetail> {
        let caller = Caller::from_proto(req.caller)?;
        let id = id::parse_id("id", &req.id)?;
        let row =
            evals::get(&self.pool, id, caller.owner_filter()).await?.ok_or(CatalogError::NotFound("eval"))?;
        let versions = evals::list_versions(&self.pool, id).await?;
        Ok(pb::EvalDetail {
            eval: Some(convert::eval(&row)),
            versions: versions.iter().map(convert::eval_version).collect::<Result<_>>()?,
        })
    }

    async fn list_evals(&self, req: pb::ListEvalsRequest) -> Result<pb::ListEvalsResponse> {
        let caller = Caller::from_proto(req.caller)?;
        let (limit, after) = page_args(req.page)?;
        let after = after.map(|a| id::parse_id("cursor", &a)).transpose()?;
        let rows = evals::list(&self.pool, caller.owner_filter(), after, limit).await?;
        let (rows, next_cursor) = paginate(rows, limit, |r| r.id.to_string());
        Ok(pb::ListEvalsResponse { evals: rows.iter().map(convert::eval).collect(), next_cursor })
    }

    async fn get_eval_snapshot(&self, req: pb::GetEvalSnapshotRequest) -> Result<pb::EvalSnapshot> {
        let caller = Caller::from_proto(req.caller)?;
        let eval_id = id::parse_id("eval_id", &req.eval_id)?;
        let eval = evals::get(&self.pool, eval_id, caller.owner_filter())
            .await?
            .ok_or(CatalogError::NotFound("eval"))?;
        let version =
            if req.version == 0 { eval.latest_version } else { positive_i32("version", req.version)? };
        let ev = evals::get_version(&self.pool, eval_id, version)
            .await?
            .ok_or(CatalogError::NotFound("eval version"))?;
        // No owner filter: the eval's owner was checked above and owned this
        // dataset version when the eval version was created.
        let dv = datasets::get_version(&self.pool, ev.dataset_version_id, None)
            .await?
            .ok_or_else(|| CatalogError::Internal("eval version references a missing dataset".into()))?;
        Ok(pb::EvalSnapshot {
            eval: Some(convert::eval(&eval)),
            eval_version: Some(convert::eval_version(&ev)?),
            dataset_version: Some(convert::dataset_version(&dv.version)),
            dataset_name: dv.dataset_name,
        })
    }
}

async fn insert_eval_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    eval_id: Uuid,
    version: i32,
    spec: &CheckedSpec,
) -> Result<evals::EvalVersionRow> {
    Ok(evals::insert_version(
        &mut **tx,
        evals::NewEvalVersion {
            id: id::new_id(),
            eval_id,
            dataset_version_id: spec.dataset_version_id,
            prompt_template: &spec.prompt_template,
            scorer_type: spec.scorer_type.as_str(),
            scorer_config: &spec.scorer_config,
        },
        version,
    )
    .await?)
}

/// A broken client stream (cancelled, reset) is reported as-is so the
/// upload is abandoned rather than committed.
fn stream_err(status: Status) -> CatalogError {
    CatalogError::invalid(format!("upload stream failed: {}", status.message()))
}

// ---------------- tonic trait: thin delegation ----------------

#[tonic::async_trait]
impl CatalogService for CatalogGrpc {
    async fn create_user(&self, r: Request<pb::CreateUserRequest>) -> GrpcResult<pb::User> {
        ok(self.create_user(r.into_inner()).await)
    }
    async fn verify_credentials(&self, r: Request<pb::VerifyCredentialsRequest>) -> GrpcResult<pb::User> {
        ok(self.verify_credentials(r.into_inner()).await)
    }
    async fn create_guest(&self, _: Request<pb::CreateGuestRequest>) -> GrpcResult<pb::User> {
        ok(self.create_guest().await)
    }
    async fn get_user(&self, r: Request<pb::GetUserRequest>) -> GrpcResult<pb::User> {
        ok(self.get_user(r.into_inner()).await)
    }
    async fn create_provider_model(
        &self,
        r: Request<pb::CreateProviderModelRequest>,
    ) -> GrpcResult<pb::ProviderModel> {
        ok(self.create_provider_model(r.into_inner()).await)
    }
    async fn update_provider_model(
        &self,
        r: Request<pb::UpdateProviderModelRequest>,
    ) -> GrpcResult<pb::ProviderModel> {
        ok(self.update_provider_model(r.into_inner()).await)
    }
    async fn get_provider_model(
        &self,
        r: Request<pb::GetProviderModelRequest>,
    ) -> GrpcResult<pb::ProviderModel> {
        ok(self.get_provider_model(r.into_inner()).await)
    }
    async fn list_provider_models(
        &self,
        r: Request<pb::ListProviderModelsRequest>,
    ) -> GrpcResult<pb::ListProviderModelsResponse> {
        ok(self.list_provider_models(r.into_inner()).await)
    }
    async fn upload_dataset(
        &self,
        r: Request<Streaming<pb::UploadDatasetRequest>>,
    ) -> GrpcResult<pb::DatasetVersion> {
        ok(self.upload_dataset(r.into_inner()).await)
    }
    async fn get_dataset(&self, r: Request<pb::GetDatasetRequest>) -> GrpcResult<pb::DatasetDetail> {
        ok(self.get_dataset(r.into_inner()).await)
    }
    async fn list_datasets(
        &self,
        r: Request<pb::ListDatasetsRequest>,
    ) -> GrpcResult<pb::ListDatasetsResponse> {
        ok(self.list_datasets(r.into_inner()).await)
    }
    async fn list_samples(&self, r: Request<pb::ListSamplesRequest>) -> GrpcResult<pb::ListSamplesResponse> {
        ok(self.list_samples(r.into_inner()).await)
    }
    async fn create_eval(&self, r: Request<pb::CreateEvalRequest>) -> GrpcResult<pb::EvalVersion> {
        ok(self.create_eval(r.into_inner()).await)
    }
    async fn create_eval_version(
        &self,
        r: Request<pb::CreateEvalVersionRequest>,
    ) -> GrpcResult<pb::EvalVersion> {
        ok(self.create_eval_version(r.into_inner()).await)
    }
    async fn get_eval(&self, r: Request<pb::GetEvalRequest>) -> GrpcResult<pb::EvalDetail> {
        ok(self.get_eval(r.into_inner()).await)
    }
    async fn list_evals(&self, r: Request<pb::ListEvalsRequest>) -> GrpcResult<pb::ListEvalsResponse> {
        ok(self.list_evals(r.into_inner()).await)
    }
    async fn get_eval_snapshot(
        &self,
        r: Request<pb::GetEvalSnapshotRequest>,
    ) -> GrpcResult<pb::EvalSnapshot> {
        ok(self.get_eval_snapshot(r.into_inner()).await)
    }
}
