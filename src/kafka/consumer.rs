//! Kafka consumer for receiving directory entries and bundles

use crate::bundle::{Bundle, DirEntry};
use crate::error::{KafkaError, KafkaResult};
use crate::kafka::config::KafkaConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::TopicPartitionList;
use std::time::Duration;
use tracing::{debug, warn};

/// Consumer for directory entries (discovery phase)
pub struct DirConsumer {
    consumer: StreamConsumer,
    topic: String,
}

impl DirConsumer {
    /// Create a new directory consumer
    pub async fn new(config: &KafkaConfig, group_id_suffix: Option<&str>) -> KafkaResult<Self> {
        let mut kafka_config = config.to_consumer_config()?;

        // Optionally add suffix to group ID for parallel consumer groups
        if let Some(suffix) = group_id_suffix {
            kafka_config.set("group.id", format!("{}-{}", config.group_id, suffix));
        }

        let consumer: StreamConsumer = kafka_config
            .create()
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        let topic = config.dirs_topic();

        consumer
            .subscribe(&[&topic])
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        Ok(Self { consumer, topic })
    }

    /// Poll for the next directory entry with timeout
    pub async fn poll(&self, timeout: Duration) -> KafkaResult<Option<(DirEntry, MessageHandle)>> {
        use futures::StreamExt;

        let message = tokio::time::timeout(timeout, self.consumer.stream().next()).await;

        match message {
            Ok(Some(result)) => {
                let msg = result.map_err(|e| KafkaError::Consumer(e.to_string()))?;

                let payload = msg.payload().ok_or_else(|| {
                    KafkaError::Deserialization("Empty message payload".into())
                })?;

                let entry: DirEntry = serde_json::from_slice(payload)
                    .map_err(|e| KafkaError::Deserialization(e.to_string()))?;

                let handle = MessageHandle {
                    topic: msg.topic().to_string(),
                    partition: msg.partition(),
                    offset: msg.offset(),
                };

                debug!("Received dir entry from {}: {}", self.topic, entry.path);

                Ok(Some((entry, handle)))
            }
            Ok(None) => Ok(None),
            Err(_) => Ok(None), // Timeout
        }
    }

    /// Commit the offset for a processed message
    pub fn commit(&self, handle: &MessageHandle) -> KafkaResult<()> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            &handle.topic,
            handle.partition,
            rdkafka::Offset::Offset(handle.offset + 1),
        )
        .map_err(|e| KafkaError::CommitFailed(e.to_string()))?;

        self.consumer
            .commit(&tpl, CommitMode::Async)
            .map_err(|e| KafkaError::CommitFailed(e.to_string()))?;

        Ok(())
    }

    /// Get the current consumer lag for the topic
    ///
    /// Calculates lag as: sum(high_watermark - committed_offset) across all assigned partitions.
    /// Returns 0 if no partitions are assigned or no offsets are committed.
    pub fn get_lag(&self) -> KafkaResult<i64> {
        use rdkafka::consumer::Consumer;

        // Get the partitions assigned to this consumer
        let assignment = self
            .consumer
            .assignment()
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        if assignment.count() == 0 {
            return Ok(0);
        }

        let mut total_lag = 0i64;

        for elem in assignment.elements() {
            let topic = elem.topic();
            let partition = elem.partition();

            // Get high watermark (latest offset in the partition)
            let watermarks = self
                .consumer
                .fetch_watermarks(topic, partition, Duration::from_secs(5));

            let high = match watermarks {
                Ok((_, high)) => high,
                Err(e) => {
                    debug!("Failed to fetch watermarks for {}:{}: {}", topic, partition, e);
                    continue;
                }
            };

            // Get the current position (next offset to be fetched)
            let position = self
                .consumer
                .position()
                .map_err(|e| KafkaError::Consumer(e.to_string()))?;

            if let Some(pos_elem) = position.elements().iter().find(|e| {
                e.topic() == topic && e.partition() == partition
            }) {
                if let rdkafka::Offset::Offset(offset) = pos_elem.offset() {
                    let partition_lag = high - offset;
                    if partition_lag > 0 {
                        total_lag += partition_lag;
                    }
                }
            }
        }

        Ok(total_lag)
    }
}

/// Consumer for bundles (processing phase)
pub struct BundleConsumer {
    consumer: StreamConsumer,
    topic: String,
}

impl BundleConsumer {
    /// Create a new bundle consumer
    pub async fn new(config: &KafkaConfig, group_id_suffix: Option<&str>) -> KafkaResult<Self> {
        let mut kafka_config = config.to_consumer_config()?;

        if let Some(suffix) = group_id_suffix {
            kafka_config.set("group.id", format!("{}-{}", config.group_id, suffix));
        }

        let consumer: StreamConsumer = kafka_config
            .create()
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        let topic = config.bundles_topic();

        consumer
            .subscribe(&[&topic])
            .map_err(|e| KafkaError::Consumer(e.to_string()))?;

        Ok(Self { consumer, topic })
    }

    /// Poll for the next bundle with timeout
    pub async fn poll(&self, timeout: Duration) -> KafkaResult<Option<(Bundle, MessageHandle)>> {
        use futures::StreamExt;

        let message = tokio::time::timeout(timeout, self.consumer.stream().next()).await;

        match message {
            Ok(Some(result)) => {
                let msg = result.map_err(|e| KafkaError::Consumer(e.to_string()))?;

                let payload = msg.payload().ok_or_else(|| {
                    KafkaError::Deserialization("Empty message payload".into())
                })?;

                let bundle: Bundle = serde_json::from_slice(payload)
                    .map_err(|e| KafkaError::Deserialization(e.to_string()))?;

                let handle = MessageHandle {
                    topic: msg.topic().to_string(),
                    partition: msg.partition(),
                    offset: msg.offset(),
                };

                debug!(
                    "Received bundle from {}: {} ({} paths)",
                    self.topic,
                    bundle.id,
                    bundle.paths.len()
                );

                Ok(Some((bundle, handle)))
            }
            Ok(None) => Ok(None),
            Err(_) => Ok(None), // Timeout
        }
    }

    /// Commit the offset for a processed message
    pub fn commit(&self, handle: &MessageHandle) -> KafkaResult<()> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            &handle.topic,
            handle.partition,
            rdkafka::Offset::Offset(handle.offset + 1),
        )
        .map_err(|e| KafkaError::CommitFailed(e.to_string()))?;

        self.consumer
            .commit(&tpl, CommitMode::Async)
            .map_err(|e| KafkaError::CommitFailed(e.to_string()))?;

        Ok(())
    }
}

/// Handle to a consumed message for later commit
#[derive(Debug, Clone)]
pub struct MessageHandle {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}
