//! Kafka integration module
//!
//! Provides producers and consumers for the directory queue,
//! bundle queue, and dead-letter queue.

pub mod config;
pub mod consumer;
pub mod producer;

pub use config::KafkaConfig;
pub use consumer::{BundleConsumer, DirConsumer, MessageHandle};
pub use producer::{BundleProducer, DirProducer, DlqProducer};
