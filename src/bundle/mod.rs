//! Bundle management module
//!
//! Bundles are batches of file paths that form the unit of work
//! for the processing phase.

pub mod types;

pub use types::{
    Bundle, BundleBuilder, DirEntry, DlqEntry, FileType, PathEntry, WorkerHeartbeat, WorkerState,
    SCHEMA_VERSION,
};
