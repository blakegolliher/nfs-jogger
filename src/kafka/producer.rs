//! Kafka producer for publishing directory entries and bundles

use crate::bundle::{Bundle, DirEntry, DlqEntry};
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::config::KafkaConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;
use std::time::Duration;
use tracing::{debug, warn};

/// Producer for directory entries (discovery phase)
pub struct DirProducer {
    producer: FutureProducer,
    topic: String,
}

impl DirProducer {
    /// Create a new directory producer
    pub async fn new(config: &KafkaConfig) -> KafkaResult<Self> {
        let producer: FutureProducer = config
            .to_producer_config()?
            .create()
            .map_err(|e| KafkaError::Producer(e.to_string()))?;

        Ok(Self {
            producer,
            topic: config.dirs_topic(),
        })
    }

    /// Send a directory entry to the queue
    pub async fn send(&self, entry: &DirEntry) -> KafkaResult<()> {
        let payload = serde_json::to_vec(entry)
            .map_err(|e| KafkaError::Serialization(e.to_string()))?;

        // Use path as key for partition locality
        let key = entry.path.as_bytes();

        let record = FutureRecord::to(&self.topic)
            .key(key)
            .payload(&payload);

        let timeout = Timeout::After(Duration::from_secs(10));

        match self.producer.send(record, timeout).await {
            Ok((partition, offset)) => {
                debug!(
                    "Published dir entry to {}[{}]@{}: {}",
                    self.topic, partition, offset, entry.path
                );
                Ok(())
            }
            Err((e, _)) => {
                warn!("Failed to publish dir entry {}: {}", entry.path, e);
                Err(KafkaError::Producer(e.to_string()))
            }
        }
    }

    /// Send multiple directory entries
    pub async fn send_batch(&self, entries: &[DirEntry]) -> KafkaResult<()> {
        for entry in entries {
            self.send(entry).await?;
        }
        Ok(())
    }
}

/// Producer for bundles (discovery -> processing phase)
pub struct BundleProducer {
    producer: FutureProducer,
    topic: String,
}

impl BundleProducer {
    /// Create a new bundle producer
    pub async fn new(config: &KafkaConfig) -> KafkaResult<Self> {
        let producer: FutureProducer = config
            .to_producer_config()?
            .create()
            .map_err(|e| KafkaError::Producer(e.to_string()))?;

        Ok(Self {
            producer,
            topic: config.bundles_topic(),
        })
    }

    /// Send a bundle to the queue
    pub async fn send(&self, bundle: &Bundle) -> KafkaResult<()> {
        let payload = serde_json::to_vec(bundle)
            .map_err(|e| KafkaError::Serialization(e.to_string()))?;

        // Use bundle ID as key
        let key = bundle.id.to_string();

        let record = FutureRecord::to(&self.topic)
            .key(key.as_bytes())
            .payload(&payload);

        let timeout = Timeout::After(Duration::from_secs(10));

        match self.producer.send(record, timeout).await {
            Ok((partition, offset)) => {
                debug!(
                    "Published bundle to {}[{}]@{}: {} ({} paths)",
                    self.topic, partition, offset, bundle.id, bundle.paths.len()
                );
                Ok(())
            }
            Err((e, _)) => {
                warn!("Failed to publish bundle {}: {}", bundle.id, e);
                Err(KafkaError::Producer(e.to_string()))
            }
        }
    }
}

/// Producer for dead-letter queue entries
pub struct DlqProducer {
    producer: FutureProducer,
    topic: String,
}

impl DlqProducer {
    /// Create a new DLQ producer
    pub async fn new(config: &KafkaConfig) -> KafkaResult<Self> {
        let producer: FutureProducer = config
            .to_producer_config()?
            .create()
            .map_err(|e| KafkaError::Producer(e.to_string()))?;

        Ok(Self {
            producer,
            topic: config.dlq_topic(),
        })
    }

    /// Send a failed bundle to the DLQ
    pub async fn send(&self, entry: &DlqEntry) -> KafkaResult<()> {
        let payload = serde_json::to_vec(entry)
            .map_err(|e| KafkaError::Serialization(e.to_string()))?;

        let key = entry.bundle.id.to_string();

        let record = FutureRecord::to(&self.topic)
            .key(key.as_bytes())
            .payload(&payload);

        let timeout = Timeout::After(Duration::from_secs(10));

        match self.producer.send(record, timeout).await {
            Ok((partition, offset)) => {
                debug!(
                    "Published to DLQ {}[{}]@{}: bundle {} - {}",
                    self.topic, partition, offset, entry.bundle.id, entry.error
                );
                Ok(())
            }
            Err((e, _)) => {
                warn!("Failed to publish to DLQ {}: {}", entry.bundle.id, e);
                Err(KafkaError::Producer(e.to_string()))
            }
        }
    }
}
