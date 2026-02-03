//! Kafka configuration
//!
//! Handles Kafka connection settings including SASL authentication
//! and SSL configuration.

use crate::error::{ConfigError, KafkaError};
use crate::settings::KafkaSettings;
use rdkafka::config::ClientConfig;
use std::time::Duration;

/// Topic names used by nfs-jogger
pub mod topics {
    /// Directory work queue for discovery coordination
    pub const DIRS: &str = "nfs-jogger-dirs";
    /// Bundle work queue for processing phase
    pub const BUNDLES: &str = "nfs-jogger-bundles";
    /// Dead-letter queue for failed bundles
    pub const DLQ: &str = "nfs-jogger-dlq";
    /// Worker heartbeat for termination detection
    pub const HEARTBEAT: &str = "nfs-jogger-discovery-heartbeat";
}

/// Kafka configuration
#[derive(Debug, Clone)]
pub struct KafkaConfig {
    /// Comma-separated list of broker addresses
    pub brokers: String,

    /// Topic name prefix (for multi-tenant deployments)
    pub topic_prefix: Option<String>,

    /// Consumer group ID
    pub group_id: String,

    /// Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)
    pub security_protocol: Option<String>,

    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
    pub sasl_mechanism: Option<String>,

    /// SASL username
    pub sasl_username: Option<String>,

    /// SASL password (read from environment)
    pub sasl_password: Option<String>,

    /// Path to SSL CA certificate
    pub ssl_ca_location: Option<String>,

    /// Producer batch size in bytes
    pub batch_size: Option<usize>,

    /// Producer linger time in milliseconds
    pub linger_ms: Option<u64>,

    /// Request timeout
    pub request_timeout: Duration,

    /// Session timeout for consumer groups
    pub session_timeout: Duration,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".to_string(),
            topic_prefix: None,
            group_id: "nfs-jogger".to_string(),
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            ssl_ca_location: None,
            batch_size: Some(16384),
            linger_ms: Some(5),
            request_timeout: Duration::from_secs(30),
            session_timeout: Duration::from_secs(30),
        }
    }
}

impl KafkaConfig {
    /// Create config from environment variables
    pub fn from_env() -> Result<Self, ConfigError> {
        let brokers = std::env::var("KAFKA_BROKERS")
            .unwrap_or_else(|_| "localhost:9092".to_string());

        let group_id = std::env::var("KAFKA_GROUP_ID")
            .unwrap_or_else(|_| "nfs-jogger".to_string());

        let security_protocol = std::env::var("KAFKA_SECURITY_PROTOCOL").ok();
        let sasl_mechanism = std::env::var("KAFKA_SASL_MECHANISM").ok();
        let sasl_username = std::env::var("KAFKA_SASL_USERNAME").ok();
        let sasl_password = std::env::var("KAFKA_SASL_PASSWORD").ok();
        let ssl_ca_location = std::env::var("KAFKA_SSL_CA_LOCATION").ok();
        let topic_prefix = std::env::var("KAFKA_TOPIC_PREFIX").ok();

        // Validate SASL config
        if sasl_mechanism.is_some() && sasl_username.is_none() {
            return Err(ConfigError::InvalidKafkaConfig(
                "SASL mechanism specified but KAFKA_SASL_USERNAME not set".into(),
            ));
        }

        Ok(Self {
            brokers,
            topic_prefix,
            group_id,
            security_protocol,
            sasl_mechanism,
            sasl_username,
            sasl_password,
            ssl_ca_location,
            ..Default::default()
        })
    }

    /// Create config from Settings structure
    pub fn from_settings(settings: &KafkaSettings) -> Self {
        Self {
            brokers: settings.brokers.clone(),
            topic_prefix: settings.topics.prefix.clone(),
            group_id: settings.group_id.clone(),
            security_protocol: settings.security_protocol.clone(),
            sasl_mechanism: settings.sasl_mechanism.clone(),
            sasl_username: settings.sasl_username.clone(),
            sasl_password: settings.sasl_password.clone(),
            ssl_ca_location: settings.ssl_ca_location.clone(),
            batch_size: Some(settings.tuning.batch_size),
            linger_ms: Some(settings.tuning.linger_ms),
            request_timeout: Duration::from_secs(settings.tuning.request_timeout_secs),
            session_timeout: Duration::from_secs(settings.tuning.session_timeout_secs),
        }
    }

    /// Get the full topic name (with optional prefix)
    pub fn topic_name(&self, base_name: &str) -> String {
        match &self.topic_prefix {
            Some(prefix) => format!("{}-{}", prefix, base_name),
            None => base_name.to_string(),
        }
    }

    /// Get the directories topic name
    pub fn dirs_topic(&self) -> String {
        self.topic_name(topics::DIRS)
    }

    /// Get the bundles topic name
    pub fn bundles_topic(&self) -> String {
        self.topic_name(topics::BUNDLES)
    }

    /// Get the DLQ topic name
    pub fn dlq_topic(&self) -> String {
        self.topic_name(topics::DLQ)
    }

    /// Get the heartbeat topic name
    pub fn heartbeat_topic(&self) -> String {
        self.topic_name(topics::HEARTBEAT)
    }

    /// Build rdkafka ClientConfig for producer
    pub fn to_producer_config(&self) -> Result<ClientConfig, KafkaError> {
        let mut config = ClientConfig::new();

        config.set("bootstrap.servers", &self.brokers);
        config.set("message.timeout.ms", self.request_timeout.as_millis().to_string());

        // Enable idempotent producer for exactly-once semantics
        config.set("enable.idempotence", "true");
        config.set("acks", "all");

        if let Some(batch_size) = self.batch_size {
            config.set("batch.size", batch_size.to_string());
        }

        if let Some(linger_ms) = self.linger_ms {
            config.set("linger.ms", linger_ms.to_string());
        }

        self.apply_security_config(&mut config)?;

        Ok(config)
    }

    /// Build rdkafka ClientConfig for consumer
    pub fn to_consumer_config(&self) -> Result<ClientConfig, KafkaError> {
        let mut config = ClientConfig::new();

        config.set("bootstrap.servers", &self.brokers);
        config.set("group.id", &self.group_id);
        config.set("session.timeout.ms", self.session_timeout.as_millis().to_string());
        config.set("enable.auto.commit", "false"); // Manual commit for at-least-once
        config.set("auto.offset.reset", "earliest");

        self.apply_security_config(&mut config)?;

        Ok(config)
    }

    /// Apply security settings to config
    fn apply_security_config(&self, config: &mut ClientConfig) -> Result<(), KafkaError> {
        if let Some(ref protocol) = self.security_protocol {
            config.set("security.protocol", protocol);
        }

        if let Some(ref mechanism) = self.sasl_mechanism {
            config.set("sasl.mechanism", mechanism);

            let username = self.sasl_username.as_ref().ok_or_else(|| {
                KafkaError::AuthFailed("SASL username required".into())
            })?;

            let password = self.sasl_password.as_ref().ok_or_else(|| {
                KafkaError::AuthFailed("SASL password required (set KAFKA_SASL_PASSWORD)".into())
            })?;

            config.set("sasl.username", username);
            config.set("sasl.password", password);
        }

        if let Some(ref ca_location) = self.ssl_ca_location {
            config.set("ssl.ca.location", ca_location);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_topic_names() {
        let config = KafkaConfig::default();
        assert_eq!(config.dirs_topic(), "nfs-jogger-dirs");
        assert_eq!(config.bundles_topic(), "nfs-jogger-bundles");

        let config_with_prefix = KafkaConfig {
            topic_prefix: Some("prod".to_string()),
            ..Default::default()
        };
        assert_eq!(config_with_prefix.dirs_topic(), "prod-nfs-jogger-dirs");
    }

    #[test]
    fn test_default_config() {
        let config = KafkaConfig::default();
        assert_eq!(config.brokers, "localhost:9092");
        assert_eq!(config.group_id, "nfs-jogger");
        assert!(config.security_protocol.is_none());
    }
}
