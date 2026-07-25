//! Bounded structured logging foundation.

use thiserror::Error;
use tracing_subscriber::EnvFilter;

/// Errors produced while configuring process-wide observability.
#[derive(Debug, Error)]
pub enum ObservabilityError {
    /// The configured filter expression is not valid.
    #[error("invalid log filter: {0}")]
    InvalidFilter(String),
    /// Another component already installed a global subscriber.
    #[error("structured logging was already initialized")]
    AlreadyInitialized,
}

/// Installs the global structured tracing subscriber.
pub fn init(filter: &str, json: bool) -> Result<(), ObservabilityError> {
    let filter = EnvFilter::try_new(filter)
        .map_err(|error| ObservabilityError::InvalidFilter(error.to_string()))?;
    let builder = tracing_subscriber::fmt().with_env_filter(filter);

    let result = if json {
        builder.json().flatten_event(true).try_init()
    } else {
        builder.compact().try_init()
    };

    result.map_err(|_| ObservabilityError::AlreadyInitialized)
}
