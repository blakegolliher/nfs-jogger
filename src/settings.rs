//! Centralized configuration management
//!
//! All configuration is defined here in one place. Configuration can be loaded from:
//! 1. A TOML config file (default: `nfs-jogger.toml` in current dir or `/etc/nfs-jogger/config.toml`)
//! 2. Environment variables (override config file)
//! 3. CLI arguments (override everything)
//!
//! # Example Config File
//!
//! ```toml
//! [kafka]
//! brokers = "kafka1:9092,kafka2:9092"
//! group_id = "nfs-jogger"
//! security_protocol = "SASL_SSL"
//! sasl_mechanism = "SCRAM-SHA-256"
//! sasl_username = "user"
//! # sasl_password loaded from KAFKA_SASL_PASSWORD env var
//!
//! [kafka.topics]
//! prefix = "prod"
//! dirs = "nfs-jogger-dirs"
//! bundles = "nfs-jogger-bundles"
//! dlq = "nfs-jogger-dlq"
//! heartbeat = "nfs-jogger-discovery-heartbeat"
//! partitions = 16
//!
//! [kafka.tuning]
//! batch_size = 16384
//! linger_ms = 5
//! request_timeout_secs = 30
//! session_timeout_secs = 30
//!
//! [vastdb]
//! endpoint = "https://vastdb.example.com"
//! database = "migration"
//! table = "filesystem"
//! # access_key loaded from VASTDB_ACCESS_KEY env var
//! # secret_key loaded from VASTDB_SECRET_KEY env var
//!
//! [discovery]
//! max_paths_per_bundle = 2000
//! max_bytes_per_bundle = "2TB"
//! readdir_chunk_size = 8192
//! readdir_buffer_size = "1MB"
//! idle_timeout_secs = 30
//!
//! [discovery.heartbeat]
//! interval_secs = 5
//! stale_threshold_secs = 30
//!
//! [worker]
//! max_retries = 3
//! retry_backoff_ms = 1000
//! max_in_flight = 10
//! ```

use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;

use crate::error::ConfigError;

/// Root configuration structure
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub kafka: KafkaSettings,
    pub vastdb: VastDbSettings,
    pub discovery: DiscoverySettings,
    pub worker: WorkerSettings,
    pub nfs: NfsSettings,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            kafka: KafkaSettings::default(),
            vastdb: VastDbSettings::default(),
            discovery: DiscoverySettings::default(),
            worker: WorkerSettings::default(),
            nfs: NfsSettings::default(),
        }
    }
}

impl Settings {
    /// Load settings from a TOML file
    pub fn from_file(path: &Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path).map_err(|e| {
            ConfigError::InvalidOutputPath {
                path: path.to_path_buf(),
                reason: e.to_string(),
            }
        })?;

        let settings: Settings = toml::from_str(&content).map_err(|e| {
            ConfigError::InvalidOutputPath {
                path: path.to_path_buf(),
                reason: format!("TOML parse error: {}", e),
            }
        })?;

        Ok(settings)
    }

    /// Load settings from default locations
    ///
    /// Searches in order:
    /// 1. `./nfs-jogger.toml`
    /// 2. `/etc/nfs-jogger/config.toml`
    /// 3. Falls back to defaults
    pub fn load() -> Self {
        let paths = [
            Path::new("nfs-jogger.toml"),
            Path::new("/etc/nfs-jogger/config.toml"),
        ];

        for path in &paths {
            if path.exists() {
                match Self::from_file(path) {
                    Ok(settings) => {
                        tracing::info!("Loaded config from {}", path.display());
                        return settings;
                    }
                    Err(e) => {
                        tracing::warn!("Failed to load {}: {}", path.display(), e);
                    }
                }
            }
        }

        tracing::debug!("Using default configuration");
        Self::default()
    }

    /// Merge environment variables into settings
    pub fn merge_env(&mut self) {
        // Kafka
        if let Ok(v) = std::env::var("KAFKA_BROKERS") {
            self.kafka.brokers = v;
        }
        if let Ok(v) = std::env::var("KAFKA_GROUP_ID") {
            self.kafka.group_id = v;
        }
        if let Ok(v) = std::env::var("KAFKA_SECURITY_PROTOCOL") {
            self.kafka.security_protocol = Some(v);
        }
        if let Ok(v) = std::env::var("KAFKA_SASL_MECHANISM") {
            self.kafka.sasl_mechanism = Some(v);
        }
        if let Ok(v) = std::env::var("KAFKA_SASL_USERNAME") {
            self.kafka.sasl_username = Some(v);
        }
        if let Ok(v) = std::env::var("KAFKA_SASL_PASSWORD") {
            self.kafka.sasl_password = Some(v);
        }
        if let Ok(v) = std::env::var("KAFKA_SSL_CA_LOCATION") {
            self.kafka.ssl_ca_location = Some(v);
        }
        if let Ok(v) = std::env::var("KAFKA_TOPIC_PREFIX") {
            self.kafka.topics.prefix = Some(v);
        }

        // VAST DB
        if let Ok(v) = std::env::var("VASTDB_ENDPOINT") {
            self.vastdb.endpoint = Some(v);
        }
        if let Ok(v) = std::env::var("VASTDB_ACCESS_KEY") {
            self.vastdb.access_key = Some(v);
        }
        if let Ok(v) = std::env::var("VASTDB_SECRET_KEY") {
            self.vastdb.secret_key = Some(v);
        }
        if let Ok(v) = std::env::var("VASTDB_DATABASE") {
            self.vastdb.database = Some(v);
        }
        if let Ok(v) = std::env::var("VASTDB_TABLE") {
            self.vastdb.table = Some(v);
        }
    }
}

/// Kafka configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct KafkaSettings {
    /// Comma-separated list of broker addresses
    pub brokers: String,

    /// Consumer group ID
    pub group_id: String,

    /// Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)
    pub security_protocol: Option<String>,

    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
    pub sasl_mechanism: Option<String>,

    /// SASL username
    pub sasl_username: Option<String>,

    /// SASL password (prefer env var KAFKA_SASL_PASSWORD)
    #[serde(skip_serializing)]
    pub sasl_password: Option<String>,

    /// Path to SSL CA certificate
    pub ssl_ca_location: Option<String>,

    /// Topic configuration
    pub topics: TopicSettings,

    /// Tuning parameters
    pub tuning: KafkaTuning,
}

impl Default for KafkaSettings {
    fn default() -> Self {
        Self {
            brokers: "localhost:9092".to_string(),
            group_id: "nfs-jogger".to_string(),
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            ssl_ca_location: None,
            topics: TopicSettings::default(),
            tuning: KafkaTuning::default(),
        }
    }
}

/// Kafka topic configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TopicSettings {
    /// Optional prefix for all topic names (multi-tenant deployments)
    pub prefix: Option<String>,

    /// Directory work queue topic name
    pub dirs: String,

    /// Bundle work queue topic name
    pub bundles: String,

    /// Dead-letter queue topic name
    pub dlq: String,

    /// Worker heartbeat topic name
    pub heartbeat: String,

    /// Default number of partitions for topic creation
    pub partitions: i32,

    /// Default replication factor for topic creation
    pub replication_factor: i32,
}

impl Default for TopicSettings {
    fn default() -> Self {
        Self {
            prefix: None,
            dirs: "nfs-jogger-dirs".to_string(),
            bundles: "nfs-jogger-bundles".to_string(),
            dlq: "nfs-jogger-dlq".to_string(),
            heartbeat: "nfs-jogger-discovery-heartbeat".to_string(),
            partitions: 16,
            replication_factor: 3,
        }
    }
}

impl TopicSettings {
    /// Get the full topic name with optional prefix
    pub fn full_name(&self, base: &str) -> String {
        match &self.prefix {
            Some(prefix) => format!("{}-{}", prefix, base),
            None => base.to_string(),
        }
    }

    pub fn dirs_topic(&self) -> String {
        self.full_name(&self.dirs)
    }

    pub fn bundles_topic(&self) -> String {
        self.full_name(&self.bundles)
    }

    pub fn dlq_topic(&self) -> String {
        self.full_name(&self.dlq)
    }

    pub fn heartbeat_topic(&self) -> String {
        self.full_name(&self.heartbeat)
    }
}

/// Kafka tuning parameters
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct KafkaTuning {
    /// Producer batch size in bytes
    pub batch_size: usize,

    /// Producer linger time in milliseconds
    pub linger_ms: u64,

    /// Request timeout in seconds
    pub request_timeout_secs: u64,

    /// Session timeout for consumer groups in seconds
    pub session_timeout_secs: u64,
}

impl Default for KafkaTuning {
    fn default() -> Self {
        Self {
            batch_size: 16384,
            linger_ms: 5,
            request_timeout_secs: 30,
            session_timeout_secs: 30,
        }
    }
}

/// VAST DB configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct VastDbSettings {
    /// VAST DB endpoint URL
    pub endpoint: Option<String>,

    /// Access key (prefer env var VASTDB_ACCESS_KEY)
    pub access_key: Option<String>,

    /// Secret key (prefer env var VASTDB_SECRET_KEY)
    #[serde(skip_serializing)]
    pub secret_key: Option<String>,

    /// Target database name
    pub database: Option<String>,

    /// Target table name
    pub table: Option<String>,
}

impl Default for VastDbSettings {
    fn default() -> Self {
        Self {
            endpoint: None,
            access_key: None,
            secret_key: None,
            database: None,
            table: None,
        }
    }
}

/// Discovery phase configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DiscoverySettings {
    /// Maximum paths per bundle
    pub max_paths_per_bundle: usize,

    /// Maximum bytes per bundle (human-readable, e.g., "2TB")
    pub max_bytes_per_bundle: String,

    /// READDIRPLUS chunk size (entries per RPC)
    pub readdir_chunk_size: usize,

    /// READDIRPLUS buffer size (human-readable, e.g., "1MB")
    pub readdir_buffer_size: String,

    /// Idle timeout for termination detection (seconds)
    pub idle_timeout_secs: u64,

    /// Heartbeat settings
    pub heartbeat: HeartbeatSettings,
}

impl Default for DiscoverySettings {
    fn default() -> Self {
        Self {
            max_paths_per_bundle: 2000,
            max_bytes_per_bundle: "2TB".to_string(),
            readdir_chunk_size: 8192,
            readdir_buffer_size: "1MB".to_string(),
            idle_timeout_secs: 30,
            heartbeat: HeartbeatSettings::default(),
        }
    }
}

impl DiscoverySettings {
    /// Parse max_bytes_per_bundle to bytes
    pub fn max_bytes(&self) -> Result<u64, ConfigError> {
        crate::config::parse_size(&self.max_bytes_per_bundle)
    }

    /// Parse readdir_buffer_size to bytes
    pub fn readdir_buffer_bytes(&self) -> Result<u32, ConfigError> {
        crate::config::parse_size(&self.readdir_buffer_size).map(|v| v as u32)
    }

    /// Get idle timeout as Duration
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(self.idle_timeout_secs)
    }
}

/// Heartbeat settings
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct HeartbeatSettings {
    /// Heartbeat publish interval in seconds
    pub interval_secs: u64,

    /// Threshold for considering a worker stale (seconds)
    pub stale_threshold_secs: u64,
}

impl Default for HeartbeatSettings {
    fn default() -> Self {
        Self {
            interval_secs: 5,
            stale_threshold_secs: 30,
        }
    }
}

impl HeartbeatSettings {
    pub fn interval(&self) -> Duration {
        Duration::from_secs(self.interval_secs)
    }

    pub fn stale_threshold(&self) -> Duration {
        Duration::from_secs(self.stale_threshold_secs)
    }
}

/// Worker (processing phase) configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WorkerSettings {
    /// Maximum retry attempts per bundle
    pub max_retries: u32,

    /// Retry backoff in milliseconds
    pub retry_backoff_ms: u64,

    /// Maximum bundles in-flight per worker
    pub max_in_flight: usize,
}

impl Default for WorkerSettings {
    fn default() -> Self {
        Self {
            max_retries: 3,
            retry_backoff_ms: 1000,
            max_in_flight: 10,
        }
    }
}

impl WorkerSettings {
    pub fn retry_backoff(&self) -> Duration {
        Duration::from_millis(self.retry_backoff_ms)
    }
}

/// NFS connection settings
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct NfsSettings {
    /// Connection timeout in seconds
    pub timeout_secs: u32,

    /// Number of connection retry attempts
    pub retries: u32,
}

impl Default for NfsSettings {
    fn default() -> Self {
        Self {
            timeout_secs: 30,
            retries: 3,
        }
    }
}

impl NfsSettings {
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_settings() {
        let settings = Settings::default();
        assert_eq!(settings.kafka.brokers, "localhost:9092");
        assert_eq!(settings.kafka.topics.partitions, 16);
        assert_eq!(settings.discovery.max_paths_per_bundle, 2000);
        assert_eq!(settings.worker.max_retries, 3);
    }

    #[test]
    fn test_topic_names() {
        let topics = TopicSettings::default();
        assert_eq!(topics.dirs_topic(), "nfs-jogger-dirs");

        let topics_with_prefix = TopicSettings {
            prefix: Some("prod".to_string()),
            ..Default::default()
        };
        assert_eq!(topics_with_prefix.dirs_topic(), "prod-nfs-jogger-dirs");
    }

    #[test]
    fn test_parse_toml() {
        let toml = r#"
            [kafka]
            brokers = "kafka1:9092,kafka2:9092"
            group_id = "my-group"

            [kafka.topics]
            prefix = "staging"
            partitions = 32

            [discovery]
            max_paths_per_bundle = 5000
        "#;

        let settings: Settings = toml::from_str(toml).unwrap();
        assert_eq!(settings.kafka.brokers, "kafka1:9092,kafka2:9092");
        assert_eq!(settings.kafka.topics.prefix, Some("staging".to_string()));
        assert_eq!(settings.kafka.topics.partitions, 32);
        assert_eq!(settings.discovery.max_paths_per_bundle, 5000);
    }
}
