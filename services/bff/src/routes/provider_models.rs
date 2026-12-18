use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use crucible_proto::catalog::v1 as pb;
use serde::Deserialize;

use crate::auth::{AdminUser, AuthUser};
use crate::dto::{CreateProviderModel, ProviderModel, UpdateProviderModel};
use crate::error::ApiResult;
use crate::extract::{JsonBody, QueryParams};
use crate::state::AppState;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    #[serde(default)]
    include_disabled: bool,
}

pub async fn list(
    State(state): State<AppState>,
    _user: AuthUser,
    QueryParams(q): QueryParams<ListQuery>,
) -> ApiResult<Json<Vec<ProviderModel>>> {
    let res = state
        .catalog
        .clone()
        .list_provider_models(pb::ListProviderModelsRequest { include_disabled: q.include_disabled })
        .await?
        .into_inner();
    Ok(Json(res.models.into_iter().map(TryInto::try_into).collect::<Result<_, _>>()?))
}

pub async fn get(
    State(state): State<AppState>,
    _user: AuthUser,
    Path(id): Path<String>,
) -> ApiResult<Json<ProviderModel>> {
    let m = state.catalog.clone().get_provider_model(pb::GetProviderModelRequest { id }).await?.into_inner();
    Ok(Json(m.try_into()?))
}

pub async fn create(
    State(state): State<AppState>,
    AdminUser(admin): AdminUser,
    JsonBody(body): JsonBody<CreateProviderModel>,
) -> ApiResult<(StatusCode, Json<ProviderModel>)> {
    let m = state.catalog.clone().create_provider_model(body.into_proto(admin.caller())).await?.into_inner();
    Ok((StatusCode::CREATED, Json(m.try_into()?)))
}

pub async fn update(
    State(state): State<AppState>,
    AdminUser(admin): AdminUser,
    Path(id): Path<String>,
    JsonBody(body): JsonBody<UpdateProviderModel>,
) -> ApiResult<Json<ProviderModel>> {
    let m =
        state.catalog.clone().update_provider_model(body.into_proto(admin.caller(), id)).await?.into_inner();
    Ok(Json(m.try_into()?))
}
