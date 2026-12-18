use tonic::{Code, Status};

/// Every failure the Orchestrator can report, converted to a gRPC `Status`
/// at the service boundary.
#[derive(Debug, thiserror::Error)]
pub enum OrchError {
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0} not found")]
    NotFound(&'static str),
    /// The request is well-formed but can't run, e.g. a disabled model.
    #[error("{0}")]
    FailedPrecondition(String),
    /// An error from the Catalog, passed through with its code.
    #[error("catalog: {}", .0.message())]
    Catalog(Status),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

pub type Result<T> = std::result::Result<T, OrchError>;

impl OrchError {
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidArgument(msg.into())
    }
}

impl From<crucible_common::id::InvalidId> for OrchError {
    fn from(e: crucible_common::id::InvalidId) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<crucible_common::cursor::InvalidCursor> for OrchError {
    fn from(e: crucible_common::cursor::InvalidCursor) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<OrchError> for Status {
    fn from(err: OrchError) -> Self {
        match err {
            OrchError::InvalidArgument(m) => Status::invalid_argument(m),
            OrchError::NotFound(what) => Status::not_found(format!("{what} not found")),
            OrchError::FailedPrecondition(m) => Status::failed_precondition(m),
            // Client-facing Catalog answers (not found, invalid, denied) keep
            // their meaning; anything else means the Catalog is unhealthy.
            OrchError::Catalog(s) => match s.code() {
                Code::InvalidArgument
                | Code::NotFound
                | Code::PermissionDenied
                | Code::FailedPrecondition => Status::new(s.code(), s.message().to_owned()),
                _ => {
                    tracing::warn!(code = ?s.code(), message = s.message(), "catalog call failed");
                    Status::unavailable("catalog unavailable")
                }
            },
            OrchError::Database(e) => {
                tracing::error!(error = %e, "database error");
                Status::internal("internal error")
            }
        }
    }
}
