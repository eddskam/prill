//! Dataset routes. Uploads are streamed: multipart chunks from the browser
//! are forwarded to the Catalog's client-streaming RPC as they arrive, so
//! the BFF never holds a whole file in memory.

use axum::Json;
use axum::extract::multipart::Field;
use axum::extract::{Multipart, Path, State};
use axum::http::StatusCode;
use bytes::Bytes;
use crucible_proto::catalog::v1 as pb;
use pb::upload_dataset_request::Payload;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::auth::AuthUser;
use crate::dto::{Dataset, DatasetDetail, DatasetVersion, Page, PageQuery, Sample};
use crate::error::{ApiError, ApiResult};
use crate::extract::QueryParams;
use crate::state::AppState;

/// Largest single gRPC message we forward; bigger multipart chunks are split.
const MAX_CHUNK: usize = 1024 * 1024;

/// `POST /datasets` — multipart fields `name`, optional `description`, then
/// `file` (must be last, so the header is known before the body streams).
pub async fn create(
    State(state): State<AppState>,
    user: AuthUser,
    mut multipart: Multipart,
) -> ApiResult<(StatusCode, Json<DatasetVersion>)> {
    let mut name = None;
    let mut description = String::new();
    while let Some(field) = multipart.next_field().await? {
        match field.name() {
            Some("name") => name = Some(field.text().await?),
            Some("description") => description = field.text().await?,
            Some("file") => {
                let name =
                    name.ok_or_else(|| ApiError::bad_request("the name field must come before file"))?;
                let header = pb::UploadHeader {
                    caller: user.caller(),
                    target: Some(pb::upload_header::Target::NewDatasetName(name)),
                    description,
                };
                let v = stream_upload(&state, header, field).await?;
                return Ok((StatusCode::CREATED, Json(v.into())));
            }
            other => return Err(unknown_field(other)),
        }
    }
    Err(ApiError::bad_request("a file field is required"))
}

/// `POST /datasets/{id}/versions` — multipart field `file`.
pub async fn create_version(
    State(state): State<AppState>,
    user: AuthUser,
    Path(dataset_id): Path<String>,
    mut multipart: Multipart,
) -> ApiResult<(StatusCode, Json<DatasetVersion>)> {
    let field =
        multipart.next_field().await?.ok_or_else(|| ApiError::bad_request("a file field is required"))?;
    if field.name() != Some("file") {
        return Err(unknown_field(field.name()));
    }
    let header = pb::UploadHeader {
        caller: user.caller(),
        target: Some(pb::upload_header::Target::DatasetId(dataset_id)),
        description: String::new(),
    };
    let v = stream_upload(&state, header, field).await?;
    Ok((StatusCode::CREATED, Json(v.into())))
}

fn unknown_field(name: Option<&str>) -> ApiError {
    ApiError::bad_request(format!("unexpected multipart field {:?}", name.unwrap_or("")))
}

/// Pumps the multipart file into the Catalog RPC. Both sides run
/// concurrently in this task; if either fails, `try_join!` drops the other,
/// which cancels the gRPC stream, and the Catalog never sees `finish`, so
/// nothing is committed.
async fn stream_upload(
    state: &AppState,
    header: pb::UploadHeader,
    field: Field<'_>,
) -> ApiResult<pb::DatasetVersion> {
    let (tx, rx) = mpsc::channel::<pb::UploadDatasetRequest>(8);
    let limit = state.settings.max_upload_bytes;
    let mut catalog = state.catalog.clone();

    let send = async move {
        let msg = |p| pb::UploadDatasetRequest { payload: Some(p) };
        // A failed send means the RPC already ended; its result carries the reason.
        if tx.send(msg(Payload::Header(header))).await.is_err() {
            return Ok(());
        }
        let mut field = field;
        let mut total = 0usize;
        while let Some(bytes) = field.chunk().await? {
            total += bytes.len();
            if total > limit {
                return Err(ApiError::payload_too_large(limit));
            }
            for piece in split(bytes) {
                if tx.send(msg(Payload::Chunk(piece.to_vec()))).await.is_err() {
                    return Ok(());
                }
            }
        }
        let _ = tx.send(msg(Payload::Finish(pb::UploadFinish { total_bytes: total as u64 }))).await;
        Ok::<(), ApiError>(())
    };
    let call = async move {
        catalog
            .upload_dataset(ReceiverStream::new(rx))
            .await
            .map(tonic::Response::into_inner)
            .map_err(ApiError::from)
    };
    let ((), version) = tokio::try_join!(send, call)?;
    Ok(version)
}

fn split(mut bytes: Bytes) -> impl Iterator<Item = Bytes> {
    std::iter::from_fn(
        move || {
            if bytes.is_empty() { None } else { Some(bytes.split_to(bytes.len().min(MAX_CHUNK))) }
        },
    )
}

pub async fn list(
    State(state): State<AppState>,
    user: AuthUser,
    QueryParams(page): QueryParams<PageQuery>,
) -> ApiResult<Json<Page<Dataset>>> {
    let res = state
        .catalog
        .clone()
        .list_datasets(pb::ListDatasetsRequest { caller: user.caller(), page: Some(page.into()) })
        .await?
        .into_inner();
    Ok(Json(Page::new(res.datasets.into_iter().map(Into::into).collect(), res.next_cursor)))
}

pub async fn get(
    State(state): State<AppState>,
    user: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<DatasetDetail>> {
    let d = state
        .catalog
        .clone()
        .get_dataset(pb::GetDatasetRequest { caller: user.caller(), id })
        .await?
        .into_inner();
    Ok(Json(d.try_into()?))
}

/// `GET /dataset-versions/{id}/samples`
pub async fn samples(
    State(state): State<AppState>,
    user: AuthUser,
    Path(dataset_version_id): Path<String>,
    QueryParams(page): QueryParams<PageQuery>,
) -> ApiResult<Json<Page<Sample>>> {
    let res = state
        .catalog
        .clone()
        .list_samples(pb::ListSamplesRequest {
            caller: user.caller(),
            dataset_version_id,
            page: Some(page.into()),
        })
        .await?
        .into_inner();
    Ok(Json(Page::new(res.samples.into_iter().map(Into::into).collect(), res.next_cursor)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_large_chunks() {
        let sizes: Vec<usize> = split(Bytes::from(vec![0u8; MAX_CHUNK * 2 + 10])).map(|b| b.len()).collect();
        assert_eq!(sizes, vec![MAX_CHUNK, MAX_CHUNK, 10]);
        assert_eq!(split(Bytes::new()).count(), 0);
    }
}
