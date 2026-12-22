use thiserror::Error;

/// Errors that can occur during event processing
#[derive(Error, Debug)]
pub enum ProcessingError {
    /// Event not found in storage
    #[error("Event not found: {0}")]
    NotFound(String),

    /// Event already processed (idempotency key conflict)
    #[error("Event already processed: {0}")]
    AlreadyProcessed(String),

    /// Event is in an invalid state for the requested operation
    #[error("Invalid event state: {0}")]
    InvalidState(String),

    /// Persistence layer error
    #[error("Persistence error: {0}")]
    Persistence(#[from] PersistenceError),

    /// Handler execution error
    #[error("Handler error: {0}")]
    Handler(String),

    /// Timeout during processing
    #[error("Processing timeout after {0}ms")]
    Timeout(u64),

    /// Maximum retries exceeded
    #[error("Maximum retries ({0}) exceeded")]
    MaxRetriesExceeded(u32),

    /// Concurrency limit reached
    #[error("Concurrency limit reached: {0}")]
    ConcurrencyLimit(String),

    /// Shutdown in progress
    #[error("Shutdown in progress")]
    ShutdownInProgress,

    /// Invalid event data
    #[error("Invalid event data: {0}")]
    InvalidEventData(String),

    /// Serialization/deserialization error
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Configuration error
    #[error("Configuration error: {0}")]
    Configuration(String),

    /// Dead letter queue error
    #[error("Dead letter error: {0}")]
    DeadLetter(String),
}

/// Errors from the persistence layer
#[derive(Error, Debug)]
pub enum PersistenceError {
    #[error("Database error: {0}")]
    Database(String),

    #[error("Transaction failed: {0}")]
    TransactionFailed(String),

    #[error("Key not found: {0}")]
    KeyNotFound(String),

    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

impl From<sled::Error> for PersistenceError {
    fn from(err: sled::Error) -> Self {
        PersistenceError::Database(err.to_string())
    }
}

/// Result type for processing operations
pub type ProcessingResult<T> = Result<T, ProcessingError>;

/// Result type for persistence operations
pub type PersistenceResult<T> = Result<T, PersistenceError>;