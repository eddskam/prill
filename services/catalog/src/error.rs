use tonic::{Code, Status};

/// Every failure the Catalog can report. Converted to a gRPC `Status` at the
/// service boundary; the BFF turns that into an HTTP status.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0} not found")]
    NotFound(&'static str),
    #[error("{0}")]
    AlreadyExists(String),
    #[error("invalid email or password")]
    InvalidCredentials,
    #[error("{0}")]
    PermissionDenied(&'static str),
    #[error("upload exceeds the {limit}-byte limit")]
    PayloadTooLarge { limit: usize },
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Storage(#[from] object_store::Error),
    #[error("{0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, CatalogError>;

impl CatalogError {
    pub fn invalid(msg: impl Into<String>) -> Self {
        Self::InvalidArgument(msg.into())
    }
}

impl From<crucible_common::id::InvalidId> for CatalogError {
    fn from(e: crucible_common::id::InvalidId) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<crucible_common::cursor::InvalidCursor> for CatalogError {
    fn from(e: crucible_common::cursor::InvalidCursor) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<CatalogError> for Status {
    fn from(err: CatalogError) -> Self {
        let code = match &err {
            CatalogError::InvalidArgument(_) => Code::InvalidArgument,
            CatalogError::NotFound(_) => Code::NotFound,
            CatalogError::AlreadyExists(_) => Code::AlreadyExists,
            CatalogError::InvalidCredentials => Code::Unauthenticated,
            CatalogError::PermissionDenied(_) => Code::PermissionDenied,
            CatalogError::PayloadTooLarge { .. } => Code::ResourceExhausted,
            CatalogError::Database(_) | CatalogError::Storage(_) | CatalogError::Internal(_) => {
                Code::Internal
            }
        };
        if code == Code::Internal {
            // Log the detail, return a generic message: internals stay internal.
            tracing::error!(error = %err, "internal error");
            return Status::internal("internal error");
        }
        Status::new(code, err.to_string())
    }
}

/// Maps a unique-constraint violation to `AlreadyExists`, passing every other
/// database error through.
pub fn on_unique_violation(err: sqlx::Error, msg: impl Into<String>) -> CatalogError {
    match &err {
        sqlx::Error::Database(db) if db.is_unique_violation() => CatalogError::AlreadyExists(msg.into()),
        _ => CatalogError::Database(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_domain_errors_to_grpc_codes() {
        let cases = [
            (CatalogError::invalid("bad"), Code::InvalidArgument),
            (CatalogError::NotFound("dataset"), Code::NotFound),
            (CatalogError::AlreadyExists("x".into()), Code::AlreadyExists),
            (CatalogError::InvalidCredentials, Code::Unauthenticated),
            (CatalogError::PermissionDenied("admin only"), Code::PermissionDenied),
            (CatalogError::PayloadTooLarge { limit: 1 }, Code::ResourceExhausted),
        ];
        for (err, code) in cases {
            assert_eq!(Status::from(err).code(), code);
        }
    }

    #[test]
    fn internal_errors_hide_details() {
        let status = Status::from(CatalogError::Internal("db password is hunter2".into()));
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), "internal error");
    }
}
