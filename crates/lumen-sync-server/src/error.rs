use http::StatusCode;
use lumen_sync_core::{SyncError, SyncFrame};

/// A rejection with a stable machine-readable `code`, rendered as JSON `{code, message}` over
/// HTTP and as an `error` frame over WebSocket. Codes are listed in `docs/design.md` §4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    pub(crate) fn unexpected_frame(kind: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "unexpected_frame",
            format!("`{kind}` is a server-to-client frame"),
        )
    }

    /// Whether the rejection is caused by the request (the session may continue) rather than by
    /// the authority itself.
    pub fn is_client_error(&self) -> bool {
        self.status.is_client_error()
    }

    pub fn into_frame(self) -> SyncFrame {
        SyncFrame::Error {
            code: self.code.to_owned(),
            message: self.message,
        }
    }
}

impl From<SyncError> for ApiError {
    fn from(err: SyncError) -> Self {
        let status = match &err {
            SyncError::InvalidFrame(_) | SyncError::Json(_) => StatusCode::BAD_REQUEST,
            SyncError::VersionAhead { .. } | SyncError::AuthorityMismatch { .. } => {
                StatusCode::CONFLICT
            }
            SyncError::ClientForbidden { .. } => StatusCode::FORBIDDEN,
            SyncError::LimitExceeded(_) => StatusCode::PAYLOAD_TOO_LARGE,
            SyncError::ClockDriftExceeded { .. }
            | SyncError::LogicalOverflow
            | SyncError::InvalidPush(_)
            | SyncError::InvalidShape(_)
            | SyncError::MutationGap { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            SyncError::CorruptRow(_)
            | SyncError::Policy(_)
            | SyncError::UnsupportedSchema { .. }
            | SyncError::Sqlite(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self::new(status, err.code(), err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_errors_map_to_documented_statuses() {
        let cases = [
            (
                SyncError::InvalidFrame("x"),
                StatusCode::BAD_REQUEST,
                "invalid_frame",
            ),
            (
                SyncError::LimitExceeded("x".to_owned()),
                StatusCode::PAYLOAD_TOO_LARGE,
                "limit_exceeded",
            ),
            (
                SyncError::VersionAhead {
                    since_version: 2,
                    server_version: 1,
                },
                StatusCode::CONFLICT,
                "version_ahead",
            ),
            (
                SyncError::MutationGap {
                    client_id: "c".to_owned(),
                    expected: 1,
                    received: 3,
                },
                StatusCode::UNPROCESSABLE_ENTITY,
                "mutation_gap",
            ),
            (
                SyncError::CorruptRow("x".to_owned()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "corrupt_row",
            ),
        ];
        for (err, status, code) in cases {
            let api = ApiError::from(err);
            assert_eq!((api.status, api.code), (status, code));
        }
    }
}
