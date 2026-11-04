use serde_json::Value;
use std::{fmt, io};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub code: String,
    pub status: u16,
    pub retryable: bool,
    pub retry_after_ms: u64,
    pub details: Option<Value>,
}

impl Error {
    pub fn new(code: impl Into<String>, status: u16) -> Self {
        Self {
            code: code.into(),
            status,
            retryable: false,
            retry_after_ms: 0,
            details: None,
        }
    }

    pub fn model(code: impl Into<String>, retryable: bool) -> Self {
        Self {
            code: code.into(),
            status: if retryable { 503 } else { 502 },
            retryable,
            retry_after_ms: 0,
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.code)
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(_: io::Error) -> Self {
        Self::new("storage-failed", 503)
    }
}

pub type Result<T> = std::result::Result<T, Error>;
