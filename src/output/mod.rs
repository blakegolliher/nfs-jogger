//! Output backends module
//!
//! Provides different output destinations for processed data.

pub mod vastdb;

#[cfg(feature = "sqlite")]
pub mod sqlite;

pub use vastdb::VastDbWriter;
