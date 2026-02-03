//! NFS client module
//!
//! This module provides NFS connectivity using libnfs FFI bindings.
//! The connection is synchronous - use spawn_blocking for async contexts.
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────┐
//! │                    NfsConnection                         │
//! │  - One per worker thread (not thread-safe)              │
//! │  - RAII cleanup (unmount + destroy on drop)             │
//! │  - Uses READDIRPLUS for names + attributes + handles    │
//! └─────────────────────────────────────────────────────────┘
//!                          │
//!                          ▼
//! ┌─────────────────────────────────────────────────────────┐
//! │                   libnfs (C FFI)                         │
//! │  - Direct NFS protocol implementation                   │
//! │  - NFSv3 support (v4 not used)                          │
//! └─────────────────────────────────────────────────────────┘
//! ```

// Pre-generated FFI bindings for libnfs
#[allow(non_upper_case_globals)]
#[allow(non_camel_case_types)]
#[allow(non_snake_case)]
#[allow(dead_code)]
#[allow(clippy::all)]
pub mod bindings;

pub mod connection;
pub mod dns_resolver;
pub mod types;

pub use connection::{resolve_dns, BigDirScanResult, NfsConnection, NfsConnectionBuilder, NfsDirHandle, RawRpcContext};
pub use connection::ffi;
pub use dns_resolver::{DnsResolver, DEFAULT_DNS_REFRESH_SECS};
pub use types::{DbEntry, DirStats, EntryType, NfsDirEntry, NfsStat, Permissions};
