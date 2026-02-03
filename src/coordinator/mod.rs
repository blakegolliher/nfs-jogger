//! Coordinator module for worker coordination
//!
//! Handles heartbeats and termination detection.

pub mod manager;

pub use manager::{HeartbeatManager, HeartbeatMonitor, TerminationDetector};
