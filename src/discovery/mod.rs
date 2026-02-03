//! Discovery phase module
//!
//! Handles scanning the NFS filesystem and producing bundles.

pub mod scanner;

pub use scanner::{seed_discovery, DiscoveryStats, DiscoveryWorker};
