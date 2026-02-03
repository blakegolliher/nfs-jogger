//! Bundle processor - processes bundles and writes to VAST DB
//!
//! Workers pull bundles from Kafka, process them, and write results
//! to VAST Database via the Python subprocess.

use crate::bundle::{Bundle, DlqEntry};
use crate::config::WorkerConfig;
use crate::error::{JoggerError, Result, VastDbError};
use crate::kafka::{BundleConsumer, DlqProducer, MessageHandle};
use crate::output::VastDbWriter;
use chrono::Utc;
use std::time::Duration;
use tokio::sync::{watch, Semaphore};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// Processing worker that consumes bundles and writes to VAST DB
pub struct ProcessingWorker {
    worker_id: String,
    config: WorkerConfig,
    shutdown: watch::Receiver<bool>,
}

impl ProcessingWorker {
    pub fn new(config: WorkerConfig, shutdown: watch::Receiver<bool>) -> Self {
        Self {
            worker_id: Uuid::new_v4().to_string(),
            config,
            shutdown,
        }
    }

    /// Run the processing worker
    pub async fn run(mut self) -> Result<ProcessingStats> {
        info!("Processing worker {} starting", self.worker_id);

        let mut stats = ProcessingStats::default();

        // Create Kafka consumer and DLQ producer
        let bundle_consumer =
            BundleConsumer::new(&self.config.kafka, Some(&self.worker_id)).await?;
        let dlq_producer = DlqProducer::new(&self.config.kafka).await?;

        // Create VAST DB writer
        let mut vastdb_writer = VastDbWriter::new(
            &self.config.vastdb_endpoint,
            &self.config.vastdb_access_key,
            &self.config.vastdb_database,
            &self.config.vastdb_table,
        )
        .await?;

        // Semaphore for bounding in-flight work
        let semaphore = Semaphore::new(self.config.max_in_flight);

        let poll_timeout = Duration::from_secs(5);

        loop {
            // Check shutdown
            if *self.shutdown.borrow() {
                info!("Worker {} received shutdown signal", self.worker_id);
                break;
            }

            // Acquire permit (bounds concurrent processing)
            let _permit = semaphore.acquire().await.unwrap();

            match bundle_consumer.poll(poll_timeout).await? {
                Some((bundle, handle)) => {
                    let bundle_id = bundle.id;
                    let path_count = bundle.paths.len();

                    match self
                        .process_bundle_with_retry(&bundle, &mut vastdb_writer, &dlq_producer)
                        .await
                    {
                        Ok(_) => {
                            stats.bundles_processed += 1;
                            stats.paths_processed += path_count as u64;
                            bundle_consumer.commit(&handle)?;
                            debug!(
                                "Worker {} processed bundle {} ({} paths)",
                                self.worker_id, bundle_id, path_count
                            );
                        }
                        Err(e) => {
                            stats.bundles_failed += 1;
                            error!(
                                "Worker {} failed bundle {} after retries: {}",
                                self.worker_id, bundle_id, e
                            );
                            // Note: DLQ send already happened in process_bundle_with_retry
                            bundle_consumer.commit(&handle)?;
                        }
                    }
                }
                None => {
                    // No work available
                    if !self.config.continuous {
                        // Check if we should exit (non-continuous mode)
                        // In real impl, we'd check consumer lag
                        debug!("Worker {} no work available", self.worker_id);
                    }
                }
            }
        }

        // Close VAST DB writer
        vastdb_writer.close().await?;

        info!(
            "Worker {} finished: {} bundles ({} paths), {} failed",
            self.worker_id,
            stats.bundles_processed,
            stats.paths_processed,
            stats.bundles_failed
        );

        Ok(stats)
    }

    async fn process_bundle_with_retry(
        &self,
        bundle: &Bundle,
        writer: &mut VastDbWriter,
        dlq_producer: &DlqProducer,
    ) -> Result<()> {
        let mut last_error = None;

        for attempt in 0..=self.config.max_retries {
            if attempt > 0 {
                // Exponential backoff
                let delay = self.config.retry_backoff * (1 << (attempt - 1));
                tokio::time::sleep(delay).await;
                warn!(
                    "Worker {} retrying bundle {} (attempt {})",
                    self.worker_id, bundle.id, attempt
                );
            }

            match self.process_bundle(bundle, writer).await {
                Ok(_) => return Ok(()),
                Err(e) => {
                    last_error = Some(e);
                }
            }
        }

        // Retries exhausted - send to DLQ
        let error = last_error.unwrap();
        let dlq_entry = DlqEntry {
            bundle: bundle.clone(),
            error: error.to_string(),
            failed_at: Utc::now(),
            worker_id: self.worker_id.clone(),
            retry_count: self.config.max_retries,
        };

        dlq_producer.send(&dlq_entry).await?;

        Err(error)
    }

    async fn process_bundle(&self, bundle: &Bundle, writer: &mut VastDbWriter) -> Result<()> {
        // Convert PathEntries to the format expected by VAST DB writer
        let entries: Vec<_> = bundle
            .paths
            .iter()
            .map(|p| {
                serde_json::json!({
                    "path": p.path,
                    "file_type": p.file_type.as_str(),
                    "size": p.size,
                    "mtime": p.mtime,
                    "mode": p.mode,
                    "uid": p.uid,
                    "gid": p.gid,
                    "inode": p.inode,
                    "nlink": p.nlink,
                    "server": bundle.server,
                    "export": bundle.export,
                    "scan_time": bundle.created_at.to_rfc3339(),
                })
            })
            .collect();

        writer.write_batch(&entries).await?;

        Ok(())
    }
}

/// Statistics from processing
#[derive(Debug, Default)]
pub struct ProcessingStats {
    pub bundles_processed: u64,
    pub bundles_failed: u64,
    pub paths_processed: u64,
}
