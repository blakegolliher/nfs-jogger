//! Bundle types for nfs-jogger
//!
//! Bundles are the unit of work for the processing phase. They contain
//! batches of file paths that need to be processed and written to VAST DB.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::nfs::types::{EntryType, NfsDirEntry};

/// Schema version for forward compatibility
pub const SCHEMA_VERSION: &str = "1";

fn default_schema_version() -> String {
    SCHEMA_VERSION.to_string()
}

/// A directory entry in the discovery queue (Kafka message)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirEntry {
    /// Schema version for compatibility
    #[serde(default = "default_schema_version")]
    pub schema_version: String,

    /// Full path from export root
    pub path: String,

    /// Directory depth from root
    pub depth: u32,

    /// NFS server hostname/IP
    pub server: String,

    /// NFS export path
    pub export: String,

    /// Cached file handle from parent's READDIRPLUS (key optimization!)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_handle: Option<Vec<u8>>,

    /// Inode number (for loop detection)
    #[serde(default)]
    pub inode: u64,
}

impl DirEntry {
    /// Create a root directory entry
    pub fn root(server: &str, export: &str) -> Self {
        Self {
            schema_version: SCHEMA_VERSION.to_string(),
            path: "/".to_string(),
            depth: 0,
            server: server.to_string(),
            export: export.to_string(),
            file_handle: None,
            inode: 0,
        }
    }

    /// Create a child directory entry
    pub fn child(
        parent_path: &str,
        name: &str,
        server: &str,
        export: &str,
        depth: u32,
        file_handle: Option<Vec<u8>>,
        inode: u64,
    ) -> Self {
        let path = if parent_path == "/" {
            format!("/{}", name)
        } else {
            format!("{}/{}", parent_path, name)
        };

        Self {
            schema_version: SCHEMA_VERSION.to_string(),
            path,
            depth,
            server: server.to_string(),
            export: export.to_string(),
            file_handle,
            inode,
        }
    }
}

/// File type enum (Serde-friendly version of EntryType)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileType {
    Regular,
    Directory,
    Symlink,
    #[serde(rename = "block_device")]
    BlockDevice,
    #[serde(rename = "char_device")]
    CharDevice,
    Fifo,
    Socket,
    Unknown,
}

impl From<EntryType> for FileType {
    fn from(et: EntryType) -> Self {
        match et {
            EntryType::File => FileType::Regular,
            EntryType::Directory => FileType::Directory,
            EntryType::Symlink => FileType::Symlink,
            EntryType::BlockDevice => FileType::BlockDevice,
            EntryType::CharDevice => FileType::CharDevice,
            EntryType::Fifo => FileType::Fifo,
            EntryType::Socket => FileType::Socket,
            EntryType::Unknown => FileType::Unknown,
        }
    }
}

impl FileType {
    /// Convert to string for database storage
    pub fn as_str(&self) -> &'static str {
        match self {
            FileType::Regular => "regular",
            FileType::Directory => "directory",
            FileType::Symlink => "symlink",
            FileType::BlockDevice => "block_device",
            FileType::CharDevice => "char_device",
            FileType::Fifo => "fifo",
            FileType::Socket => "socket",
            FileType::Unknown => "unknown",
        }
    }
}

/// A file/entry within a bundle
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PathEntry {
    /// Full path from export root
    pub path: String,

    /// Entry type
    pub file_type: FileType,

    /// File size in bytes
    pub size: u64,

    /// Last modification time (Unix timestamp)
    pub mtime: i64,

    /// File mode (type + permissions)
    pub mode: u32,

    /// Owner user ID
    pub uid: u32,

    /// Owner group ID
    pub gid: u32,

    /// Inode number
    pub inode: u64,

    /// Number of hard links
    pub nlink: u32,

    /// Number of 512-byte blocks allocated
    #[serde(default)]
    pub blocks: u64,

    /// Last access time (optional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atime: Option<i64>,

    /// Status change time (optional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ctime: Option<i64>,
}

impl PathEntry {
    /// Create from NfsDirEntry
    pub fn from_nfs_entry(entry: &NfsDirEntry, parent_path: &str) -> Self {
        let path = if parent_path == "/" {
            format!("/{}", entry.name)
        } else {
            format!("{}/{}", parent_path, entry.name)
        };

        Self {
            path,
            file_type: entry.entry_type.into(),
            size: entry.size(),
            mtime: entry.mtime().unwrap_or(0),
            mode: entry.mode().unwrap_or(0),
            uid: entry.uid().unwrap_or(0),
            gid: entry.gid().unwrap_or(0),
            inode: entry.inode,
            nlink: entry.nlink().unwrap_or(1) as u32,
            blocks: entry.blocks(),
            atime: entry.atime(),
            ctime: entry.ctime(),
        }
    }
}

/// A bundle of paths to process (Kafka message)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bundle {
    /// Schema version
    #[serde(default = "default_schema_version")]
    pub schema_version: String,

    /// Unique bundle identifier
    pub id: Uuid,

    /// NFS server this bundle came from
    pub server: String,

    /// NFS export path
    pub export: String,

    /// Paths in this bundle
    pub paths: Vec<PathEntry>,

    /// Total size of all files in bundle (bytes)
    pub total_size: u64,

    /// Bundle creation timestamp
    pub created_at: DateTime<Utc>,
}

impl Bundle {
    /// Get the number of paths in this bundle
    pub fn len(&self) -> usize {
        self.paths.len()
    }

    /// Check if the bundle is empty
    pub fn is_empty(&self) -> bool {
        self.paths.is_empty()
    }
}

/// Builder for accumulating paths into bundles
pub struct BundleBuilder {
    server: String,
    export: String,
    paths: Vec<PathEntry>,
    total_size: u64,
    max_paths: usize,
    max_bytes: u64,
}

impl BundleBuilder {
    /// Create a new bundle builder
    ///
    /// # Arguments
    /// * `server` - NFS server hostname
    /// * `export` - NFS export path
    /// * `max_paths` - Maximum number of paths per bundle (default: 2000)
    /// * `max_bytes` - Maximum total bytes per bundle (default: 2TB)
    pub fn new(server: &str, export: &str, max_paths: usize, max_bytes: u64) -> Self {
        Self {
            server: server.to_string(),
            export: export.to_string(),
            paths: Vec::with_capacity(max_paths),
            total_size: 0,
            max_paths,
            max_bytes,
        }
    }

    /// Add an entry. Returns Some(Bundle) if bundle is now full.
    pub fn add(&mut self, entry: PathEntry) -> Option<Bundle> {
        self.total_size += entry.size;
        self.paths.push(entry);

        if self.paths.len() >= self.max_paths || self.total_size >= self.max_bytes {
            Some(self.build_and_reset())
        } else {
            None
        }
    }

    /// Check if the builder has any pending entries
    pub fn has_pending(&self) -> bool {
        !self.paths.is_empty()
    }

    /// Get the number of pending entries
    pub fn pending_count(&self) -> usize {
        self.paths.len()
    }

    /// Finish and return any remaining bundle
    pub fn finish(self) -> Option<Bundle> {
        if self.paths.is_empty() {
            None
        } else {
            Some(Bundle {
                schema_version: SCHEMA_VERSION.to_string(),
                id: Uuid::new_v4(),
                server: self.server,
                export: self.export,
                paths: self.paths,
                total_size: self.total_size,
                created_at: Utc::now(),
            })
        }
    }

    fn build_and_reset(&mut self) -> Bundle {
        let bundle = Bundle {
            schema_version: SCHEMA_VERSION.to_string(),
            id: Uuid::new_v4(),
            server: self.server.clone(),
            export: self.export.clone(),
            paths: std::mem::replace(&mut self.paths, Vec::with_capacity(self.max_paths)),
            total_size: self.total_size,
            created_at: Utc::now(),
        };
        self.total_size = 0;
        bundle
    }
}

/// Worker heartbeat message (for termination detection)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHeartbeat {
    pub worker_id: String,
    pub state: WorkerState,
    pub timestamp: DateTime<Utc>,
    /// Consumer group lag as seen by this worker (optional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_lag: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerState {
    Initializing,
    Idle,
    Processing,
    ShuttingDown,
}

/// Dead-letter queue entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DlqEntry {
    pub bundle: Bundle,
    pub error: String,
    pub failed_at: DateTime<Utc>,
    pub worker_id: String,
    pub retry_count: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dir_entry_root() {
        let entry = DirEntry::root("server.local", "/export");
        assert_eq!(entry.path, "/");
        assert_eq!(entry.depth, 0);
        assert_eq!(entry.server, "server.local");
    }

    #[test]
    fn test_dir_entry_child() {
        let entry = DirEntry::child("/data", "subdir", "server", "/export", 2, None, 12345);
        assert_eq!(entry.path, "/data/subdir");
        assert_eq!(entry.depth, 2);
    }

    #[test]
    fn test_bundle_builder() {
        let mut builder = BundleBuilder::new("server", "/export", 3, u64::MAX);

        let entry1 = PathEntry {
            path: "/file1.txt".into(),
            file_type: FileType::Regular,
            size: 100,
            mtime: 0,
            mode: 0o100644,
            uid: 0,
            gid: 0,
            inode: 1,
            nlink: 1,
            blocks: 1,
            atime: None,
            ctime: None,
        };

        assert!(builder.add(entry1.clone()).is_none());
        assert!(builder.add(entry1.clone()).is_none());

        // Third entry should trigger bundle creation
        let bundle = builder.add(entry1.clone());
        assert!(bundle.is_some());
        assert_eq!(bundle.unwrap().paths.len(), 3);

        // Builder should be reset
        assert!(!builder.has_pending());
    }

    #[test]
    fn test_bundle_builder_finish() {
        let mut builder = BundleBuilder::new("server", "/export", 100, u64::MAX);

        let entry = PathEntry {
            path: "/file.txt".into(),
            file_type: FileType::Regular,
            size: 50,
            mtime: 0,
            mode: 0o100644,
            uid: 0,
            gid: 0,
            inode: 1,
            nlink: 1,
            blocks: 1,
            atime: None,
            ctime: None,
        };

        builder.add(entry);

        let bundle = builder.finish();
        assert!(bundle.is_some());
        assert_eq!(bundle.unwrap().paths.len(), 1);
    }

    #[test]
    fn test_file_type_serialization() {
        let ft = FileType::Regular;
        let json = serde_json::to_string(&ft).unwrap();
        assert_eq!(json, "\"regular\"");

        let ft: FileType = serde_json::from_str("\"block_device\"").unwrap();
        assert_eq!(ft, FileType::BlockDevice);
    }
}
