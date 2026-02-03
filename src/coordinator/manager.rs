//! Coordinator manager for worker heartbeats and termination detection
//!
//! Manages the heartbeat topic for tracking worker states and
//! implementing the distributed termination protocol.

use crate::bundle::{WorkerHeartbeat, WorkerState};
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::KafkaConfig;
use chrono::Utc;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, info, warn};

/// Heartbeat manager for discovery workers
pub struct HeartbeatManager {
    producer: FutureProducer,
    topic: String,
    worker_id: String,
}

impl HeartbeatManager {
    /// Create a new heartbeat manager
    pub async fn new(config: &KafkaConfig, worker_id: &str) -> KafkaResult<Self> {
        let producer: FutureProducer = config
            .to_producer_config()?
            .create()
            .map_err(|e| KafkaError::Producer(e.to_string()))?;

        Ok(Self {
            producer,
            topic: config.heartbeat_topic(),
            worker_id: worker_id.to_string(),
        })
    }

    /// Publish a heartbeat
    pub async fn publish(&self, state: WorkerState, observed_lag: Option<i64>) -> KafkaResult<()> {
        let heartbeat = WorkerHeartbeat {
            worker_id: self.worker_id.clone(),
            state,
            timestamp: Utc::now(),
            observed_lag,
        };

        let payload = serde_json::to_vec(&heartbeat)
            .map_err(|e| KafkaError::Serialization(e.to_string()))?;

        let record = FutureRecord::to(&self.topic)
            .key(self.worker_id.as_bytes())
            .payload(&payload);

        let timeout = Timeout::After(Duration::from_secs(5));

        self.producer
            .send(record, timeout)
            .await
            .map_err(|(e, _)| KafkaError::Producer(e.to_string()))?;

        debug!("Published heartbeat: {:?}", state);

        Ok(())
    }
}

/// Monitor for tracking worker heartbeats
pub struct HeartbeatMonitor {
    consumer: StreamConsumer,
    states: HashMap<String, (WorkerState, Instant)>,
    stale_threshold: Duration,
}

impl HeartbeatMonitor {
    /// Create a new heartbeat monitor
    pub async fn new(config: &KafkaConfig, stale_threshold: Duration) -> KafkaResult<Self> {
        let mut kafka_config = config.to_consumer_config()?;
        // Use a unique group ID so we see all heartbeats
        kafka_config.set("group.id", format!("{}-monitor-{}", config.group_id, uuid::Uuid::new_v4()));

        let consumer: StreamConsumer = kafka_config
            .create()
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        consumer
            .subscribe(&[&config.heartbeat_topic()])
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        Ok(Self {
            consumer,
            states: HashMap::new(),
            stale_threshold,
        })
    }

    /// Update from heartbeat messages (non-blocking)
    pub async fn poll(&mut self) -> KafkaResult<()> {
        use futures::StreamExt;
        use rdkafka::message::Message;

        // Poll with short timeout
        let timeout = Duration::from_millis(100);
        let result = tokio::time::timeout(timeout, self.consumer.stream().next()).await;

        if let Ok(Some(Ok(msg))) = result {
            if let Some(payload) = msg.payload() {
                if let Ok(heartbeat) = serde_json::from_slice::<WorkerHeartbeat>(payload) {
                    self.states
                        .insert(heartbeat.worker_id, (heartbeat.state, Instant::now()));
                }
            }
        }

        // Remove stale entries
        self.states
            .retain(|_, (_, last_seen)| last_seen.elapsed() < self.stale_threshold);

        Ok(())
    }

    /// Check if all known workers are idle
    pub fn all_workers_idle(&self) -> bool {
        if self.states.is_empty() {
            return false; // No workers known
        }

        self.states
            .values()
            .all(|(state, _)| *state == WorkerState::Idle)
    }

    /// Get the count of known workers
    pub fn worker_count(&self) -> usize {
        self.states.len()
    }

    /// Get the count of processing workers
    pub fn processing_count(&self) -> usize {
        self.states
            .values()
            .filter(|(state, _)| *state == WorkerState::Processing)
            .count()
    }

    /// Get the count of idle workers
    pub fn idle_count(&self) -> usize {
        self.states
            .values()
            .filter(|(state, _)| *state == WorkerState::Idle)
            .count()
    }

    /// Get all worker states (for status display)
    pub fn get_worker_states(&self) -> Vec<(String, WorkerState, Duration)> {
        self.states
            .iter()
            .map(|(id, (state, last_seen))| {
                (id.clone(), *state, last_seen.elapsed())
            })
            .collect()
    }
}

/// Check if discovery is complete
///
/// Returns true if:
/// 1. All known workers are Idle
/// 2. Consumer lag is zero
/// 3. This has been true for the specified duration
pub struct TerminationDetector {
    monitor: HeartbeatMonitor,
    stable_since: Option<Instant>,
    stable_duration: Duration,
}

impl TerminationDetector {
    pub fn new(monitor: HeartbeatMonitor, stable_duration: Duration) -> Self {
        Self {
            monitor,
            stable_since: None,
            stable_duration,
        }
    }

    /// Check if discovery should terminate
    ///
    /// Returns true if termination conditions have been met for stable_duration.
    pub async fn should_terminate(&mut self, consumer_lag: i64) -> KafkaResult<bool> {
        // Update heartbeat state
        self.monitor.poll().await?;

        let all_idle = self.monitor.all_workers_idle();
        let no_lag = consumer_lag == 0;

        if all_idle && no_lag && self.monitor.worker_count() > 0 {
            if let Some(since) = self.stable_since {
                if since.elapsed() >= self.stable_duration {
                    info!(
                        "Termination conditions met: {} workers idle, lag=0 for {:?}",
                        self.monitor.worker_count(),
                        since.elapsed()
                    );
                    return Ok(true);
                }
            } else {
                self.stable_since = Some(Instant::now());
                debug!("Termination conditions first met, starting stability timer");
            }
        } else {
            if self.stable_since.is_some() {
                debug!(
                    "Termination conditions no longer met: idle={}, lag={}, workers={}",
                    all_idle,
                    consumer_lag,
                    self.monitor.worker_count()
                );
            }
            self.stable_since = None;
        }

        Ok(false)
    }
}
