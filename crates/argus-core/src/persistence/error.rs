//! This module contains the error types for the persistence layer.

use thiserror::Error;

/// Which database constraint rejected a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintKind {
    Unique,
    ForeignKey,
    NotNull,
    Check,
}

/// Errors that can occur in the persistence layer.
#[derive(Error, Debug)]
pub enum PersistenceError {
    /// A general error occurred during a data store operation.
    #[error("A data store operation failed: {0}")]
    OperationFailed(String),

    /// The requested item was not found in the data store.
    #[error("The requested item was not found")]
    NotFound,

    /// An error occurred during serialization or deserialization.
    #[error("Failed to serialize or deserialize data: {0}")]
    SerializationError(String),

    /// An error occurred during a database migration.
    #[error("A data migration failed: {0}")]
    MigrationError(String),

    /// An invalid configuration or input was provided.
    #[error("An invalid configuration or input was provided: {0}")]
    InvalidInput(String),

    /// A database constraint rejected the write; `source` is the driver error.
    #[error("A database constraint rejected the write ({kind:?}): {source}")]
    ConstraintViolation {
        kind: ConstraintKind,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    /// The ABI is in use by one or more monitors.
    #[error("ABI is in use by monitors: {0:?}")]
    AbiInUse(Vec<String>),

    /// A monitor write named an ABI absent from `abis` at write time.
    #[error("Monitor references an unknown ABI: {0}")]
    UnknownAbi(String),
}
