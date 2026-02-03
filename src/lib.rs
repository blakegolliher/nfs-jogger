//! nfs-jogger - Distributed NFS filesystem walker
//!
//! This crate provides a distributed NFS filesystem walker designed for
//! massive data migrations. It uses Apache Kafka for work coordination
//! and VAST Database for output storage.
//!
//! # Architecture
//!
//! The system operates in two phases:
//!
//! 1. **Discovery Phase**: Workers scan NFS directories and produce bundles
//!    of file metadata to a Kafka topic.
//!
//! 2. **Processing Phase**: Workers consume bundles and write file metadata
//!    to VAST Database.
//!
//! # Modules
//!
//! - [`nfs`]: NFS client using libnfs FFI bindings
//! - [`kafka`]: Kafka producers and consumers for work coordination
//! - [`bundle`]: Bundle types and builders
//! - [`discovery`]: Discovery phase workers
//! - [`worker`]: Processing phase workers
//! - [`output`]: Output backends (VAST DB, SQLite)
//! - [`coordinator`]: Heartbeat monitoring and termination detection
//! - [`config`]: CLI and runtime configuration
//! - [`error`]: Error types

pub mod bundle;
pub mod config;
pub mod coordinator;
pub mod discovery;
pub mod error;
pub mod kafka;
pub mod nfs;
pub mod output;
pub mod settings;
pub mod worker;

// Re-export commonly used types at crate root
pub use bundle::{Bundle, BundleBuilder, DirEntry, PathEntry};
pub use config::{CliArgs, Command, DiscoveryConfig, NfsUrl, WorkerConfig};
pub use error::{JoggerError, KafkaError, NfsError, Result, VastDbError};
pub use kafka::KafkaConfig;
