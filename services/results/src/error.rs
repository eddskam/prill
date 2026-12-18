use tonic::Status;

/// Every failure the Results service can report, converted to a gRPC
/// `Status` at the service boundary.
#[derive(Debug, thiserror::Error)]
pub enum ResultsError {
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

pub type Result<T> = std::result::Result<T, ResultsError>;

impl ResultsError {
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidArgument(msg.into())
    }
}

impl From<crucible_common::id::InvalidId> for ResultsError {
    fn from(e: crucible_common::id::InvalidId) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<crucible_common::cursor::InvalidCursor> for ResultsError {
    fn from(e: crucible_common::cursor::InvalidCursor) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<ResultsError> for Status {
    fn from(err: ResultsError) -> Self {
        match err {
            ResultsError::InvalidArgument(m) => Status::invalid_argument(m),
            ResultsError::NotFound(what) => Status::not_found(format!("{what} not found")),
            ResultsError::Database(e) => {
                tracing::error!(error = %e, "database error");
                Status::internal("internal error")
            }
        }
    }
}
