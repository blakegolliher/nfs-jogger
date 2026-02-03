//! Discovery scanner - walks NFS filesystem and produces bundles
//!
//! The scanner pulls directories from the Kafka directory queue,
//! runs READDIRPLUS, pushes child directories back, and accumulates
//! files into bundles.
//!
//! # Architecture
//!
//! Each discovery worker:
//! 1. Consumes a directory entry from Kafka (with optional cached file handle)
//! 2. Calls READDIRPLUS to list entries (using file handle if available)
//! 3. For each subdirectory: publishes to dir queue with its file handle
//! 4. For each file: adds to bundle builder, publishes when full
//!
//! # Termination Protocol
//!
//! Workers use a heartbeat-based termination protocol:
//! 1. Each worker publishes its state (Idle/Processing) every 5 seconds
//! 2. Workers monitor all other workers via the heartbeat topic
//! 3. Termination occurs when ALL workers are Idle AND consumer lag is 0
//!    for a sustained period (default 30 seconds)

use crate::bundle::{BundleBuilder, DirEntry, PathEntry, WorkerState};
use crate::config::DiscoveryConfig;
use crate::coordinator::{HeartbeatManager, HeartbeatMonitor, TerminationDetector};
use crate::error::{JoggerError, Result};
use crate::kafka::{BundleProducer, DirConsumer, DirProducer};
use crate::nfs::{EntryType, NfsConnection, NfsConnectionBuilder, NfsDirEntry};
use std::collections::HashSet;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Chunk size for READDIRPLUS operations (number of entries per RPC)
const READDIR_CHUNK_SIZE: usize = 8192;

/// Heartbeat interval
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);

/// Stale threshold for heartbeats (workers not heard from in this time are considered dead)
const HEARTBEAT_STALE_THRESHOLD: Duration = Duration::from_secs(30);

/// Discovery worker that scans directories and produces bundles
pub struct DiscoveryWorker {
    worker_id: String,
    config: DiscoveryConfig,
    shutdown: watch::Receiver<bool>,
}

/// Results from scanning a single directory
struct ScanResult {
    /// Child directories to enqueue (with file handles for cache)
    child_dirs: Vec<DirEntry>,
    /// File entries to add to bundles
    file_entries: Vec<PathEntry>,
    /// Number of entries skipped (. and ..)
    skipped: usize,
}

impl DiscoveryWorker {
    pub fn new(config: DiscoveryConfig, shutdown: watch::Receiver<bool>) -> Self {
        Self {
            worker_id: Uuid::new_v4().to_string(),
            config,
            shutdown,
        }
    }

    /// Run the discovery worker
    ///
    /// This runs in a dedicated thread (via spawn_blocking) with its own
    /// single-threaded tokio runtime for async Kafka operations.
    pub async fn run(mut self) -> Result<DiscoveryStats> {
        info!("Discovery worker {} starting", self.worker_id);

        let mut stats = DiscoveryStats::default();
        let mut state = WorkerState::Initializing;
        let mut last_heartbeat = Instant::now();

        // Track visited inodes for loop detection
        let mut visited_inodes: HashSet<(String, u64)> = HashSet::new();

        // Create Kafka consumers/producers
        let dir_consumer = DirConsumer::new(&self.config.kafka, Some(&self.worker_id)).await?;
        let dir_producer = DirProducer::new(&self.config.kafka).await?;
        let bundle_producer = BundleProducer::new(&self.config.kafka).await?;

        // Create heartbeat manager and termination detector
        let heartbeat_mgr = HeartbeatManager::new(&self.config.kafka, &self.worker_id).await?;
        let heartbeat_monitor = HeartbeatMonitor::new(&self.config.kafka, HEARTBEAT_STALE_THRESHOLD).await?;
        let mut termination_detector = TerminationDetector::new(heartbeat_monitor, self.config.idle_timeout);

        // Publish initial heartbeat
        heartbeat_mgr.publish(WorkerState::Initializing, None).await.ok();

        // Create NFS connection
        let nfs_url = self.config.nfs_url.clone();
        let timeout = self.config.timeout;
        let retries = self.config.retries;

        let nfs = NfsConnectionBuilder::new(nfs_url)
            .timeout(timeout)
            .retries(retries)
            .readdir_buffer_size(1024 * 1024) // 1MB buffer for large directories
            .connect()
            .map_err(|e| {
                JoggerError::Worker(crate::error::WorkerError::InitFailed {
                    id: self.worker_id.clone(),
                    reason: e.to_string(),
                })
            })?;

        info!(
            "Worker {} connected to {}:{}",
            self.worker_id,
            nfs.server(),
            nfs.export()
        );

        // Create bundle builder
        let mut bundler = BundleBuilder::new(
            nfs.server(),
            nfs.export(),
            self.config.max_paths,
            self.config.max_bytes,
        );

        state = WorkerState::Idle;

        loop {
            // Check shutdown signal
            if *self.shutdown.borrow() {
                info!("Worker {} received shutdown signal", self.worker_id);
                heartbeat_mgr.publish(WorkerState::ShuttingDown, None).await.ok();
                break;
            }

            // Publish heartbeat if interval elapsed
            if last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL {
                let lag = dir_consumer.get_lag().ok();
                heartbeat_mgr.publish(state, lag).await.ok();
                last_heartbeat = Instant::now();
            }

            // Poll for directory work (short timeout for responsive heartbeats)
            match dir_consumer.poll(Duration::from_secs(1)).await? {
                Some((dir_entry, handle)) => {
                    state = WorkerState::Processing;

                    // Check depth limit
                    if let Some(max_depth) = self.config.max_depth {
                        if dir_entry.depth > max_depth {
                            debug!("Skipping {} - exceeds max depth", dir_entry.path);
                            dir_consumer.commit(&handle)?;
                            continue;
                        }
                    }

                    // Check for loops via inode
                    let inode_key = (dir_entry.server.clone(), dir_entry.inode);
                    if dir_entry.inode != 0 && visited_inodes.contains(&inode_key) {
                        debug!("Skipping already visited inode: {}", dir_entry.path);
                        dir_consumer.commit(&handle)?;
                        continue;
                    }
                    if dir_entry.inode != 0 {
                        visited_inodes.insert(inode_key);
                    }

                    // Check exclusion patterns
                    if self.config.is_excluded(&dir_entry.path) {
                        debug!("Skipping excluded path: {}", dir_entry.path);
                        dir_consumer.commit(&handle)?;
                        continue;
                    }

                    // Scan the directory (synchronous NFS operation)
                    match self.scan_directory(&nfs, &dir_entry) {
                        Ok(scan_result) => {
                            stats.dirs_processed += 1;
                            let num_subdirs = scan_result.child_dirs.len();
                            let num_files = scan_result.file_entries.len();

                            // Publish child directories to Kafka
                            for child_dir in scan_result.child_dirs {
                                if let Err(e) = dir_producer.send(&child_dir).await {
                                    warn!("Failed to enqueue directory {}: {}", child_dir.path, e);
                                    stats.errors += 1;
                                }
                            }

                            // Add files to bundler, publish full bundles
                            for entry in scan_result.file_entries {
                                stats.files_found += 1;
                                if let Some(bundle) = bundler.add(entry) {
                                    stats.bundles_produced += 1;
                                    if let Err(e) = bundle_producer.send(&bundle).await {
                                        warn!("Failed to publish bundle: {}", e);
                                        stats.errors += 1;
                                    }
                                }
                            }

                            debug!(
                                "Processed {}: {} subdirs, {} files",
                                dir_entry.path,
                                num_subdirs,
                                num_files
                            );
                        }
                        Err(e) => {
                            stats.errors += 1;
                            // Log but continue - some errors are recoverable
                            if is_recoverable_error(&e) {
                                warn!(
                                    "Worker {} skipping {}: {}",
                                    self.worker_id, dir_entry.path, e
                                );
                            } else {
                                warn!(
                                    "Worker {} failed to process {}: {}",
                                    self.worker_id, dir_entry.path, e
                                );
                            }
                        }
                    }

                    dir_consumer.commit(&handle)?;
                    state = WorkerState::Idle;
                }
                None => {
                    // No work available - check for termination using heartbeat protocol
                    state = WorkerState::Idle;

                    let lag = dir_consumer.get_lag().unwrap_or(0);
                    if termination_detector.should_terminate(lag).await? {
                        info!(
                            "Worker {} terminating: all workers idle, zero lag",
                            self.worker_id
                        );
                        break;
                    }
                }
            }
        }

        // Flush remaining bundle
        if let Some(bundle) = bundler.finish() {
            stats.bundles_produced += 1;
            if let Err(e) = bundle_producer.send(&bundle).await {
                warn!("Failed to publish final bundle: {}", e);
                stats.errors += 1;
            }
        }

        // Final heartbeat indicating shutdown
        heartbeat_mgr.publish(WorkerState::ShuttingDown, None).await.ok();

        info!(
            "Worker {} finished: {} dirs, {} files, {} bundles, {} errors",
            self.worker_id,
            stats.dirs_processed,
            stats.files_found,
            stats.bundles_produced,
            stats.errors
        );

        Ok(stats)
    }

    /// Scan a directory using READDIRPLUS
    ///
    /// Uses cached file handle if available (avoids LOOKUP RPC), otherwise
    /// falls back to path-based access.
    fn scan_directory(&self, nfs: &NfsConnection, dir_entry: &DirEntry) -> Result<ScanResult> {
        let mut child_dirs = Vec::new();
        let mut file_entries = Vec::new();
        let mut skipped = 0;

        let server = &dir_entry.server;
        let export = &dir_entry.export;
        let parent_path = &dir_entry.path;
        let depth = dir_entry.depth;

        // Callback to process each chunk of entries
        let mut process_entries = |entries: Vec<NfsDirEntry>| -> bool {
            for entry in entries {
                // Skip . and ..
                if entry.is_special() {
                    skipped += 1;
                    continue;
                }

                // Build child path
                let child_path = if parent_path == "/" {
                    format!("/{}", entry.name)
                } else {
                    format!("{}/{}", parent_path, entry.name)
                };

                // Check exclusion patterns
                if self.config.is_excluded(&child_path) {
                    debug!("Skipping excluded: {}", child_path);
                    continue;
                }

                match entry.entry_type {
                    EntryType::Directory => {
                        // Create DirEntry with cached file handle
                        let child_dir = DirEntry::child(
                            parent_path,
                            &entry.name,
                            server,
                            export,
                            depth + 1,
                            entry.file_handle.clone(),
                            entry.inode,
                        );
                        child_dirs.push(child_dir);
                    }
                    _ => {
                        // Create PathEntry for files, symlinks, etc.
                        let path_entry = PathEntry::from_nfs_entry(&entry, parent_path);
                        file_entries.push(path_entry);
                    }
                }
            }
            true // Continue processing
        };

        // Use file handle if available, otherwise use path
        let result = if let Some(ref fh) = dir_entry.file_handle {
            debug!("Reading {} by file handle", parent_path);
            nfs.readdir_plus_by_fh(fh, READDIR_CHUNK_SIZE, &mut process_entries)
        } else {
            debug!("Reading {} by path", parent_path);
            nfs.readdir_plus_with_fh(parent_path, READDIR_CHUNK_SIZE, &mut process_entries)
        };

        result.map_err(|e| JoggerError::Nfs(e))?;

        Ok(ScanResult {
            child_dirs,
            file_entries,
            skipped,
        })
    }
}

/// Check if an error is recoverable (can skip and continue)
fn is_recoverable_error(e: &JoggerError) -> bool {
    match e {
        JoggerError::Nfs(nfs_err) => nfs_err.is_recoverable(),
        _ => false,
    }
}

/// Statistics from discovery
#[derive(Debug, Default, Clone)]
pub struct DiscoveryStats {
    pub dirs_processed: u64,
    pub files_found: u64,
    pub bundles_produced: u64,
    pub errors: u64,
}

/// Seed the discovery queue with the root directory
pub async fn seed_discovery(config: &DiscoveryConfig) -> Result<()> {
    let dir_producer = DirProducer::new(&config.kafka).await?;

    let root = DirEntry::root(&config.nfs_url.server, &config.nfs_url.export);

    dir_producer.send(&root).await?;

    info!(
        "Seeded discovery with root directory: {}",
        config.nfs_url.to_display_string()
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_discovery_stats_default() {
        let stats = DiscoveryStats::default();
        assert_eq!(stats.dirs_processed, 0);
        assert_eq!(stats.files_found, 0);
        assert_eq!(stats.bundles_produced, 0);
        assert_eq!(stats.errors, 0);
    }
}
