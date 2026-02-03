//! Worker module for processing phase
//!
//! Handles consuming bundles and writing to VAST DB.

pub mod processor;

pub use processor::{ProcessingStats, ProcessingWorker};
