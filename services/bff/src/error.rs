//! One JSON error shape for every failure:
//! `{"error": {"code": "not_found", "message": "dataset not found"}}`.

use std::time::Duration;

use axum::Json;
use axum::extract::multipart::MultipartError;
use axum::http::StatusCode;
use axum::http::header::RETRY_AFTER;
use axum::response::{IntoResponse, Response};
use serde_json::json;
use tonic::Code;

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
    /// Sent as `Retry-After`.
    pub retry_after: Option<Duration>,
}

pub type ApiResult<T> = Result<T, ApiError>;

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self { status, code, message: message.into(), retry_after: None }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_argument", message)
    }

    pub fn unauthenticated(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "unauthenticated", message)
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(StatusCode::FORBIDDEN, "permission_denied", message)
    }

    pub fn payload_too_large(limit: usize) -> Self {
        Self::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            format!("upload exceeds the {limit}-byte limit"),
        )
    }

    pub fn too_many_requests(wait: Duration) -> Self {
        let secs = wait.as_millis().div_ceil(1000).max(1);
        let when = match secs {
            1 => "a second".to_owned(),
            2..=90 => format!("{secs} seconds"),
            _ => format!("{} minutes", secs.div_ceil(60)),
        };
        Self {
            retry_after: Some(wait),
            ..Self::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                format!("too many attempts from your network; try again in {when}"),
            )
        }
    }

    pub fn internal() -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", "internal error")
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({ "error": { "code": self.code, "message": self.message } });
        let mut res = (self.status, Json(body)).into_response();
        if let Some(wait) = self.retry_after {
            let secs = u64::try_from(wait.as_millis().div_ceil(1000)).unwrap_or(u64::MAX).max(1);
            res.headers_mut().insert(RETRY_AFTER, secs.into());
        }
        res
    }
}

/// Translates a Catalog (or any downstream gRPC) failure into HTTP.
/// Downstream messages are passed through for client errors, which the
/// Catalog writes for end users; server-side failures get a generic message.
impl From<tonic::Status> for ApiError {
    fn from(s: tonic::Status) -> Self {
        let (status, code) = match s.code() {
            Code::InvalidArgument | Code::OutOfRange => (StatusCode::BAD_REQUEST, "invalid_argument"),
            Code::NotFound => (StatusCode::NOT_FOUND, "not_found"),
            Code::AlreadyExists => (StatusCode::CONFLICT, "already_exists"),
            Code::FailedPrecondition | Code::Aborted => (StatusCode::CONFLICT, "conflict"),
            Code::PermissionDenied => (StatusCode::FORBIDDEN, "permission_denied"),
            Code::Unauthenticated => (StatusCode::UNAUTHORIZED, "unauthenticated"),
            Code::ResourceExhausted => (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
            Code::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            Code::DeadlineExceeded => (StatusCode::GATEWAY_TIMEOUT, "timeout"),
            _ => {
                tracing::error!(code = ?s.code(), message = s.message(), "downstream error");
                return Self::internal();
            }
        };
        if status.is_server_error() {
            tracing::warn!(code = ?s.code(), message = s.message(), "downstream unavailable");
            return Self::new(status, code, "a backend service is unavailable, try again shortly");
        }
        Self::new(status, code, s.message())
    }
}

impl From<MultipartError> for ApiError {
    fn from(e: MultipartError) -> Self {
        if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
            Self::new(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", e.body_text())
        } else {
            Self::bad_request(format!("malformed multipart body: {}", e.body_text()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_grpc_codes_to_http() {
        let cases = [
            (Code::InvalidArgument, StatusCode::BAD_REQUEST),
            (Code::NotFound, StatusCode::NOT_FOUND),
            (Code::AlreadyExists, StatusCode::CONFLICT),
            (Code::PermissionDenied, StatusCode::FORBIDDEN),
            (Code::Unauthenticated, StatusCode::UNAUTHORIZED),
            (Code::ResourceExhausted, StatusCode::PAYLOAD_TOO_LARGE),
            (Code::Unavailable, StatusCode::SERVICE_UNAVAILABLE),
            (Code::DeadlineExceeded, StatusCode::GATEWAY_TIMEOUT),
            (Code::Internal, StatusCode::INTERNAL_SERVER_ERROR),
        ];
        for (grpc, http) in cases {
            assert_eq!(ApiError::from(tonic::Status::new(grpc, "x")).status, http, "{grpc:?}");
        }
    }

    #[test]
    fn rate_limits_say_when_to_come_back() {
        let e = ApiError::too_many_requests(Duration::from_millis(41_200));
        assert!(e.message.ends_with("try again in 42 seconds"), "{}", e.message);
        assert_eq!(e.into_response().headers()[RETRY_AFTER], "42");
        let e = ApiError::too_many_requests(Duration::from_secs(50 * 60));
        assert!(e.message.ends_with("try again in 50 minutes"), "{}", e.message);
    }

    #[test]
    fn hides_downstream_details_on_server_errors() {
        let e = ApiError::from(tonic::Status::internal("connection string leaked"));
        assert_eq!(e.message, "internal error");
        let e = ApiError::from(tonic::Status::unavailable("tcp connect error 10.0.0.3"));
        assert!(!e.message.contains("10.0.0.3"));
        let e = ApiError::from(tonic::Status::not_found("dataset not found"));
        assert_eq!(e.message, "dataset not found");
    }
}
