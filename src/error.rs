/// Errors returned by raiosqlite operations.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The underlying rusqlite error.
    #[error("{0}")]
    Sqlite(#[from] rusqlite::Error),

    /// The connection has been closed.
    #[error("connection closed")]
    ConnectionClosed,

    /// The worker thread panicked or the channel was dropped.
    #[error("worker thread failed: {0}")]
    WorkerGone(String),
}

/// Convenience alias for `Result<T, raiosqlite::Error>`.
pub type Result<T> = std::result::Result<T, Error>;

/// SQLite error code — re-exported for convenience.
pub use rusqlite::ErrorCode;

impl Error {
    /// If this is a SQLite error, return its error code.
    pub fn sqlite_error_code(&self) -> Option<ErrorCode> {
        match self {
            Error::Sqlite(e) => e.sqlite_error_code(),
            _ => None,
        }
    }
}

impl From<tokio::sync::oneshot::error::RecvError> for Error {
    fn from(_: tokio::sync::oneshot::error::RecvError) -> Self {
        Error::WorkerGone("response channel dropped".into())
    }
}

