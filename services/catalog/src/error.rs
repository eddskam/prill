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
    #[error(
        "this upload would take you over your {} MB of storage ({} MB used)",
        megabytes(*.limit),
        megabytes(*.used)
    )]
    StorageFull { limit: u64, used: u64 },
    #[error("{0}")]
    FailedPrecondition(&'static str),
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

/// Bytes as megabytes, to one decimal: `10`, `2.5`.
fn megabytes(bytes: u64) -> String {
    let tenths = (bytes * 10).div_ceil(1024 * 1024);
    if tenths.is_multiple_of(10) {
        (tenths / 10).to_string()
    } else {
        format!("{}.{}", tenths / 10, tenths % 10)
    }
}

impl From<prill_common::id::InvalidId> for CatalogError {
    fn from(e: prill_common::id::InvalidId) -> Self {
        Self::InvalidArgument(e.to_string())
    }
}

impl From<prill_common::cursor::InvalidCursor> for CatalogError {
    fn from(e: prill_common::cursor::InvalidCursor) -> Self {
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
            CatalogError::PayloadTooLarge { .. } | CatalogError::StorageFull { .. } => {
                Code::ResourceExhausted
            }
            CatalogError::FailedPrecondition(_) => Code::FailedPrecondition,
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
            (CatalogError::StorageFull { limit: 1, used: 0 }, Code::ResourceExhausted),
            (CatalogError::FailedPrecondition("full"), Code::FailedPrecondition),
        ];
        for (err, code) in cases {
            assert_eq!(Status::from(err).code(), code);
        }
    }

    #[test]
    fn storage_is_reported_in_megabytes() {
        let mb = 1024 * 1024;
        let e = CatalogError::StorageFull { limit: 10 * mb, used: 5 * mb / 2 };
        assert_eq!(e.to_string(), "this upload would take you over your 10 MB of storage (2.5 MB used)");
    }

    #[test]
    fn internal_errors_hide_details() {
        let status = Status::from(CatalogError::Internal("db password is hunter2".into()));
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), "internal error");
    }
}
