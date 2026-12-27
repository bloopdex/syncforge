//! The error model (docs/architecture.md §7). Messages never contain row values or credentials.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorKind {
    /// Invalid configuration or command-line usage.
    Config,
    /// Network-level failure talking to a system; transient.
    Connection,
    /// Authentication or authorization refused (e.g. expired credentials); not retried.
    Auth,
    /// An operation exceeded its deadline; transient.
    Timeout,
    /// The database refused a statement for a non-transient reason.
    Database,
    /// Source and destination schemas are incompatible, or a schema changed in a way the policy refuses.
    Schema,
    /// A record failed validation or transformation.
    InvalidRecord,
    /// A conflict blocked progress.
    Conflict,
    /// SyncForge's own state (state store or destination checkpoint) is missing, corrupt or inconsistent.
    State,
    /// Another runner holds the pipeline, or this runner's lease was superseded.
    Locked,
    /// A bug or an impossible condition.
    Internal,
}

impl ErrorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorKind::Config => "config",
            ErrorKind::Connection => "connection",
            ErrorKind::Auth => "auth",
            ErrorKind::Timeout => "timeout",
            ErrorKind::Database => "database",
            ErrorKind::Schema => "schema",
            ErrorKind::InvalidRecord => "invalid_record",
            ErrorKind::Conflict => "conflict",
            ErrorKind::State => "state",
            ErrorKind::Locked => "locked",
            ErrorKind::Internal => "internal",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
    pub hint: Option<String>,
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Error {
            kind,
            message: message.into(),
            hint: None,
        }
    }
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }
    pub fn config(m: impl Into<String>) -> Self {
        Self::new(ErrorKind::Config, m)
    }
    pub fn state(m: impl Into<String>) -> Self {
        Self::new(ErrorKind::State, m)
    }
    pub fn schema(m: impl Into<String>) -> Self {
        Self::new(ErrorKind::Schema, m)
    }
    pub fn internal(m: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, m)
    }
    pub fn invalid(m: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidRecord, m)
    }
    /// Transient errors are retried by the executor with backoff; all others stop the stream.
    pub fn is_transient(&self) -> bool {
        matches!(self.kind, ErrorKind::Connection | ErrorKind::Timeout)
    }
    /// Prefixes the message with context, keeping kind and hint.
    pub fn context(mut self, ctx: impl fmt::Display) -> Self {
        self.message = format!("{ctx}: {}", self.message);
        self
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} error: {}", self.kind.as_str(), self.message)?;
        if let Some(h) = &self.hint {
            write!(f, " (hint: {h})")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {}
