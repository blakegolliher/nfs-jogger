//! Error types for nfs-jogger
//!
//! This module defines a comprehensive error hierarchy that covers:
//! - NFS connection and protocol errors
//! - Kafka producer/consumer errors
//! - VAST DB writing errors
//! - Configuration and CLI errors
//! - Worker/coordinator errors
//!
//! Design philosophy:
//! - Use thiserror for structured error types in library code
//! - Errors should be actionable - include context about what to do
//! - Preserve error chains for debugging

use std::path::PathBuf;
use thiserror::Error;

/// Top-level error type for nfs-jogger
#[derive(Error, Debug)]
pub enum JoggerError {
    /// NFS-related errors
    #[error("NFS error: {0}")]
    Nfs(#[from] NfsError),

    /// Kafka errors
    #[error("Kafka error: {0}")]
    Kafka(#[from] KafkaError),

    /// VAST DB errors
    #[error("VAST DB error: {0}")]
    VastDb(#[from] VastDbError),

    /// Configuration errors
    #[error("Configuration error: {0}")]
    Config(#[from] ConfigError),

    /// Worker/coordinator errors
    #[error("Worker error: {0}")]
    Worker(#[from] WorkerError),

    /// I/O errors (file operations, etc.)
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Serialization errors
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Interrupted by signal
    #[error("Operation interrupted by signal")]
    Interrupted,

    /// Channel closed unexpectedly
    #[error("Channel closed unexpectedly")]
    ChannelClosed,
}

/// NFS connection and protocol errors
#[derive(Error, Debug, Clone)]
pub enum NfsError {
    /// Failed to parse NFS URL
    #[error("Invalid NFS URL '{url}': {reason}")]
    InvalidUrl { url: String, reason: String },

    /// Failed to initialize NFS context
    #[error("Failed to initialize NFS context: {0}")]
    InitFailed(String),

    /// Connection failed
    #[error("Failed to connect to NFS server '{server}': {reason}")]
    ConnectionFailed { server: String, reason: String },

    /// Mount failed
    #[error("Failed to mount export '{export}' on '{server}': {reason}")]
    MountFailed {
        server: String,
        export: String,
        reason: String,
    },

    /// Directory operation failed
    #[error("Failed to read directory '{path}': {reason}")]
    ReadDirFailed { path: String, reason: String },

    /// Stat operation failed
    #[error("Failed to stat '{path}': {reason}")]
    StatFailed { path: String, reason: String },

    /// Permission denied
    #[error("Permission denied: '{path}'")]
    PermissionDenied { path: String },

    /// Path not found
    #[error("Path not found: '{path}'")]
    NotFound { path: String },

    /// Stale file handle (server-side change detected)
    #[error("Stale file handle for '{path}' - filesystem changed during scan")]
    StaleHandle { path: String },

    /// Operation timed out
    #[error("Operation timed out after {attempts} attempts: '{path}'")]
    Timeout { path: String, attempts: u32 },

    /// Generic NFS error with error code
    #[error("NFS error {code}: {message}")]
    Protocol { code: i32, message: String },
}

impl NfsError {
    /// Check if this error is recoverable (can retry or skip)
    pub fn is_recoverable(&self) -> bool {
        matches!(
            self,
            NfsError::PermissionDenied { .. }
                | NfsError::NotFound { .. }
                | NfsError::StaleHandle { .. }
                | NfsError::Timeout { .. }
        )
    }

    /// Check if this error should trigger a reconnection attempt
    pub fn should_reconnect(&self) -> bool {
        matches!(
            self,
            NfsError::StaleHandle { .. } | NfsError::ConnectionFailed { .. }
        )
    }
}

/// Kafka errors
#[derive(Error, Debug)]
pub enum KafkaError {
    /// Producer error
    #[error("Kafka producer error: {0}")]
    Producer(String),

    /// Consumer error
    #[error("Kafka consumer error: {0}")]
    Consumer(String),

    /// Connection/broker error
    #[error("Kafka connection error to '{brokers}': {reason}")]
    Connection { brokers: String, reason: String },

    /// Topic does not exist
    #[error("Kafka topic '{topic}' does not exist")]
    TopicNotFound { topic: String },

    /// Message serialization error
    #[error("Failed to serialize message: {0}")]
    Serialization(String),

    /// Message deserialization error
    #[error("Failed to deserialize message: {0}")]
    Deserialization(String),

    /// Commit failed
    #[error("Failed to commit offset: {0}")]
    CommitFailed(String),

    /// Authentication error
    #[error("Kafka authentication failed: {0}")]
    AuthFailed(String),

    /// Timeout
    #[error("Kafka operation timed out: {0}")]
    Timeout(String),
}

impl From<rdkafka::error::KafkaError> for KafkaError {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        KafkaError::Producer(e.to_string())
    }
}

/// VAST DB errors
#[derive(Error, Debug)]
pub enum VastDbError {
    /// Connection failed
    #[error("Failed to connect to VAST DB at '{endpoint}': {reason}")]
    ConnectionFailed { endpoint: String, reason: String },

    /// Authentication failed
    #[error("VAST DB authentication failed: {0}")]
    AuthFailed(String),

    /// Table creation failed
    #[error("Failed to create table '{table}': {reason}")]
    TableCreationFailed { table: String, reason: String },

    /// Write/insert failed
    #[error("Failed to write batch to VAST DB: {0}")]
    WriteFailed(String),

    /// Python subprocess error
    #[error("VAST DB writer subprocess error: {0}")]
    SubprocessError(String),

    /// IPC protocol error
    #[error("VAST DB IPC protocol error: {0}")]
    IpcError(String),

    /// Transaction failed
    #[error("VAST DB transaction failed: {0}")]
    TransactionFailed(String),
}

/// Configuration and CLI errors
#[derive(Error, Debug)]
pub enum ConfigError {
    /// Invalid worker count
    #[error("Invalid worker count {count}: must be between 1 and {max}")]
    InvalidWorkerCount { count: usize, max: usize },

    /// Invalid bundle size
    #[error("Invalid bundle max paths {size}: must be between {min} and {max}")]
    InvalidBundleSize { size: usize, min: usize, max: usize },

    /// Invalid exclude pattern
    #[error("Invalid exclude pattern '{pattern}': {reason}")]
    InvalidExcludePattern { pattern: String, reason: String },

    /// Missing required configuration
    #[error("Missing required configuration: {0}")]
    MissingRequired(String),

    /// Invalid Kafka configuration
    #[error("Invalid Kafka configuration: {0}")]
    InvalidKafkaConfig(String),

    /// Invalid VAST DB configuration
    #[error("Invalid VAST DB configuration: {0}")]
    InvalidVastDbConfig(String),

    /// Environment variable not set
    #[error("Environment variable '{name}' not set")]
    EnvVarNotSet { name: String },

    /// Invalid size string
    #[error("Invalid size '{value}': {reason}")]
    InvalidSize { value: String, reason: String },

    /// Output path error
    #[error("Invalid output path '{path}': {reason}")]
    InvalidOutputPath { path: PathBuf, reason: String },
}

/// Worker/coordinator errors
#[derive(Error, Debug)]
pub enum WorkerError {
    /// Worker panicked
    #[error("Worker {id} panicked: {message}")]
    Panicked { id: String, message: String },

    /// Worker initialization failed
    #[error("Failed to initialize worker {id}: {reason}")]
    InitFailed { id: String, reason: String },

    /// All workers died
    #[error("All workers have terminated unexpectedly")]
    AllWorkersDead,

    /// NFS error during worker operation
    #[error("Worker {id} NFS error: {source}")]
    NfsError { id: String, source: NfsError },

    /// Heartbeat timeout
    #[error("Worker {id} heartbeat timeout")]
    HeartbeatTimeout { id: String },

    /// Coordination error
    #[error("Coordination error: {0}")]
    CoordinationError(String),
}

/// Result type alias for JoggerError
pub type Result<T> = std::result::Result<T, JoggerError>;

/// Result type alias for NfsError
pub type NfsResult<T> = std::result::Result<T, NfsError>;

/// Result type alias for KafkaError
pub type KafkaResult<T> = std::result::Result<T, KafkaError>;

/// Result type alias for VastDbError
pub type VastDbResult<T> = std::result::Result<T, VastDbError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_nfs_error_recoverable() {
        let perm_denied = NfsError::PermissionDenied {
            path: "/test".into(),
        };
        assert!(perm_denied.is_recoverable());

        let conn_failed = NfsError::ConnectionFailed {
            server: "server".into(),
            reason: "timeout".into(),
        };
        assert!(!conn_failed.is_recoverable());
    }

    #[test]
    fn test_error_conversion() {
        let nfs_err = NfsError::NotFound {
            path: "/missing".into(),
        };
        let jogger_err: JoggerError = nfs_err.into();
        assert!(matches!(jogger_err, JoggerError::Nfs(_)));
    }
}
