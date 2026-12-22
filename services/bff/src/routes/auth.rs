use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum_extra::extract::CookieJar;
use prill_proto::catalog::v1 as pb;

use crate::auth::{AuthUser, JwtKeys, Role};
use crate::dto::{AuthOptions, Credentials, Session, User};
use crate::error::{ApiError, ApiResult};
use crate::extract::JsonBody;
use crate::ratelimit::{Action, ClientAddr};
use crate::state::AppState;

pub fn start_session(
    state: &AppState,
    jar: CookieJar,
    user: pb::User,
) -> ApiResult<(CookieJar, Json<Session>)> {
    let user = User::try_from(user)?;
    let id = user.id.parse().map_err(|_| ApiError::internal())?;
    let (token, lifetime) = state.jwt.issue(id, user.role, user.expires_at)?;
    let jar = jar.add(JwtKeys::session_cookie(token.clone(), lifetime, state.settings.cookie_secure));
    Ok((
        jar,
        Json(Session { user, access_token: token, token_type: "Bearer", expires_in: lifetime.as_secs() }),
    ))
}

/// Which ways in this server offers, for the sign-in page.
pub async fn options(State(state): State<AppState>) -> Json<AuthOptions> {
    Json(AuthOptions { signup: state.settings.signup, guest: state.settings.guest_access })
}

pub async fn register(
    State(state): State<AppState>,
    client: ClientAddr,
    jar: CookieJar,
    JsonBody(body): JsonBody<Credentials>,
) -> ApiResult<(StatusCode, CookieJar, Json<Session>)> {
    if !state.settings.signup {
        return Err(ApiError::forbidden("this server doesn't take new accounts"));
    }
    state.rate_limiter.check(Action::SignIn, client).await?;
    let user = state
        .catalog
        .clone()
        .create_user(pb::CreateUserRequest {
            email: body.email,
            password: body.password,
            role: Role::Member.to_proto() as i32,
        })
        .await?
        .into_inner();
    let (jar, session) = start_session(&state, jar, user)?;
    Ok((StatusCode::CREATED, jar, session))
}

pub async fn login(
    State(state): State<AppState>,
    client: ClientAddr,
    jar: CookieJar,
    JsonBody(body): JsonBody<Credentials>,
) -> ApiResult<(CookieJar, Json<Session>)> {
    state.rate_limiter.check(Action::SignIn, client).await?;
    let user = state
        .catalog
        .clone()
        .verify_credentials(pb::VerifyCredentialsRequest { email: body.email, password: body.password })
        .await?
        .into_inner();
    start_session(&state, jar, user)
}

/// Clears the browser cookie. Tokens are stateless, so an already-copied
/// bearer token stays valid until it expires; a revocation list would fix
/// that and is a deliberate later addition.
pub async fn logout(State(state): State<AppState>, jar: CookieJar) -> (StatusCode, CookieJar) {
    (StatusCode::NO_CONTENT, jar.add(JwtKeys::clear_cookie(state.settings.cookie_secure)))
}

pub async fn me(State(state): State<AppState>, user: AuthUser) -> ApiResult<Json<User>> {
    let u =
        state.catalog.clone().get_user(pb::GetUserRequest { id: user.id.to_string() }).await?.into_inner();
    Ok(Json(u.try_into()?))
}
