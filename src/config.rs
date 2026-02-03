//! Configuration types for nfs-jogger
//!
//! This module defines:
//! - CLI argument parsing using clap derive macros
//! - Runtime configuration with validation
//! - NFS URL parsing (from nfs-walker)
//!
//! Configuration is loaded in order of precedence (highest first):
//! 1. CLI arguments
//! 2. Environment variables
//! 3. Config file (--config or default locations)
//! 4. Built-in defaults

use crate::error::{ConfigError, NfsError};
use crate::kafka::KafkaConfig;
use crate::settings::Settings;
use clap::{Parser, Subcommand};
use regex::Regex;
use std::path::PathBuf;
use std::sync::LazyLock;
use std::time::Duration;

/// Maximum reasonable worker count
const MAX_WORKERS: usize = 512;

/// Regex for parsing NFS URLs
static NFS_URL_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:nfs://)?([^:/]+)(:\d+)?(/[^\s]*)$").expect("Invalid NFS URL regex")
});

/// Distributed NFS filesystem walker for massive data migrations
#[derive(Parser, Debug, Clone)]
#[command(
    name = "nfs-jogger",
    version,
    about = "Distributed NFS filesystem walker for massive data migrations and indexing",
    long_about = "Walks an NFS filesystem using distributed workers coordinated via Kafka.\n\n\
                  Phase 1 (discover): Scan directories, publish file bundles to Kafka.\n\
                  Phase 2 (work): Process bundles, write results to VAST Database.",
    after_help = "EXAMPLES:\n    \
        nfs-jogger discover nfs://server/export --kafka-brokers kafka:9092\n    \
        nfs-jogger work --kafka-brokers kafka:9092 --vastdb-endpoint https://vastdb:443\n    \
        nfs-jogger status --kafka-brokers kafka:9092\n    \
        nfs-jogger admin create-topics --kafka-brokers kafka:9092"
)]
pub struct CliArgs {
    #[command(subcommand)]
    pub command: Command,

    /// Path to config file (default: ./nfs-jogger.toml or /etc/nfs-jogger/config.toml)
    #[arg(short = 'c', long, global = true, value_name = "FILE")]
    pub config: Option<PathBuf>,

    /// Kafka broker addresses (comma-separated)
    #[arg(long, env = "KAFKA_BROKERS", global = true)]
    pub kafka_brokers: Option<String>,

    /// Kafka consumer group ID
    #[arg(long, env = "KAFKA_GROUP_ID", global = true)]
    pub kafka_group_id: Option<String>,

    /// Kafka SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)
    #[arg(long, env = "KAFKA_SASL_MECHANISM", global = true)]
    pub kafka_sasl_mechanism: Option<String>,

    /// Kafka SASL username
    #[arg(long, env = "KAFKA_SASL_USERNAME", global = true)]
    pub kafka_sasl_username: Option<String>,

    /// Kafka security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)
    #[arg(long, env = "KAFKA_SECURITY_PROTOCOL", global = true)]
    pub kafka_security_protocol: Option<String>,

    /// Path to SSL CA certificate
    #[arg(long, env = "KAFKA_SSL_CA_LOCATION", global = true)]
    pub kafka_ssl_ca_location: Option<String>,

    /// Kafka topic prefix for multi-tenant deployments
    #[arg(long, env = "KAFKA_TOPIC_PREFIX", global = true)]
    pub kafka_topic_prefix: Option<String>,

    /// Enable verbose logging
    #[arg(short, long, global = true)]
    pub verbose: bool,

    /// Output logs as JSON
    #[arg(long, global = true)]
    pub json_logs: bool,

    /// Prometheus metrics endpoint address
    #[arg(long, env = "METRICS_ADDR", global = true)]
    pub metrics_addr: Option<String>,
}

#[derive(Subcommand, Debug, Clone)]
pub enum Command {
    /// Discover phase - scan filesystem and create bundles
    Discover {
        /// NFS path to scan (nfs://server/export or server:/export)
        #[arg(value_name = "NFS_URL")]
        nfs_url: String,

        /// Number of discovery workers
        #[arg(short = 'w', long, default_value = "16")]
        workers: usize,

        /// Maximum paths per bundle
        #[arg(long, default_value = "2000")]
        max_paths: usize,

        /// Maximum bytes per bundle (e.g., "2TB", "500GB")
        #[arg(long, default_value = "2TB")]
        max_size: String,

        /// Maximum directory depth (unlimited if not set)
        #[arg(short = 'd', long)]
        max_depth: Option<u32>,

        /// Exclude paths matching pattern (can be repeated)
        #[arg(long = "exclude", action = clap::ArgAction::Append)]
        exclude_patterns: Vec<String>,

        /// NFS connection timeout in seconds
        #[arg(long, default_value = "30")]
        timeout: u32,

        /// Number of retry attempts for transient errors
        #[arg(long, default_value = "3")]
        retries: u32,

        /// Idle timeout for termination detection (seconds)
        #[arg(long, default_value = "30")]
        idle_timeout: u64,
    },

    /// Processing phase - process bundles and write to VAST DB
    Work {
        /// Number of processing workers
        #[arg(short = 'w', long, default_value = "8")]
        workers: usize,

        /// VAST DB endpoint URL (can also be set in config file or VASTDB_ENDPOINT env)
        #[arg(long, env = "VASTDB_ENDPOINT")]
        vastdb_endpoint: Option<String>,

        /// VAST DB access key (can also be set in config file or VASTDB_ACCESS_KEY env)
        #[arg(long, env = "VASTDB_ACCESS_KEY")]
        vastdb_access_key: Option<String>,

        /// VAST DB database name (can also be set in config file or VASTDB_DATABASE env)
        #[arg(long, env = "VASTDB_DATABASE")]
        vastdb_database: Option<String>,

        /// VAST DB table name (can also be set in config file or VASTDB_TABLE env)
        #[arg(long, env = "VASTDB_TABLE")]
        vastdb_table: Option<String>,

        /// Maximum retry attempts per bundle
        #[arg(long)]
        max_retries: Option<u32>,

        /// Retry backoff in milliseconds
        #[arg(long)]
        retry_backoff_ms: Option<u64>,

        /// Maximum bundles in-flight per worker
        #[arg(long)]
        max_in_flight: Option<usize>,

        /// Run continuously (don't exit when queue is empty)
        #[arg(long)]
        continuous: bool,
    },

    /// Show queue and worker status
    Status,

    /// Administrative commands
    Admin {
        #[command(subcommand)]
        action: AdminAction,
    },
}

#[derive(Subcommand, Debug, Clone)]
pub enum AdminAction {
    /// Create required Kafka topics
    CreateTopics {
        /// Number of partitions for topics
        #[arg(long, default_value = "16")]
        partitions: i32,

        /// Replication factor
        #[arg(long, default_value = "3")]
        replication: i32,
    },

    /// Reset/clear all queues
    Reset {
        /// Confirm reset (required)
        #[arg(long)]
        confirm: bool,
    },
}

/// Parsed NFS URL components
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NfsUrl {
    /// NFS server hostname or IP
    pub server: String,

    /// Optional port (default is 2049)
    pub port: Option<u16>,

    /// Export path (must start with /)
    pub export: String,

    /// Subpath within the export (may be empty)
    pub subpath: String,
}

impl NfsUrl {
    /// Parse an NFS URL string
    pub fn parse(url: &str) -> Result<Self, NfsError> {
        let url = url.trim();

        if let Some(caps) = NFS_URL_REGEX.captures(url) {
            let server = caps
                .get(1)
                .ok_or_else(|| NfsError::InvalidUrl {
                    url: url.to_string(),
                    reason: "Missing server".into(),
                })?
                .as_str()
                .to_string();

            let port = caps.get(2).and_then(|m| {
                m.as_str()
                    .trim_start_matches(':')
                    .parse::<u16>()
                    .ok()
            });

            let full_path = caps
                .get(3)
                .ok_or_else(|| NfsError::InvalidUrl {
                    url: url.to_string(),
                    reason: "Missing export path".into(),
                })?
                .as_str();

            let (export, subpath) = Self::split_export_path(full_path);

            return Ok(Self {
                server,
                port,
                export,
                subpath,
            });
        }

        // Try legacy format: server:/export
        let legacy_url = url.strip_prefix("nfs://").unwrap_or(url);
        if let Some(idx) = legacy_url.find(":/") {
            let server = legacy_url[..idx].to_string();
            let full_path = &legacy_url[idx + 1..];
            let (export, subpath) = Self::split_export_path(full_path);

            if server.is_empty() {
                return Err(NfsError::InvalidUrl {
                    url: url.to_string(),
                    reason: "Empty server name".into(),
                });
            }

            return Ok(Self {
                server,
                port: None,
                export,
                subpath,
            });
        }

        Err(NfsError::InvalidUrl {
            url: url.to_string(),
            reason: "Expected format: nfs://server/export or server:/export".into(),
        })
    }

    fn split_export_path(path: &str) -> (String, String) {
        let path = path.trim_end_matches('/');

        if path.is_empty() || path == "/" {
            return ("/".to_string(), String::new());
        }

        let without_leading = path.trim_start_matches('/');
        if let Some(idx) = without_leading.find('/') {
            let export = format!("/{}", &without_leading[..idx]);
            let subpath = without_leading[idx..].to_string();
            (export, subpath)
        } else {
            (path.to_string(), String::new())
        }
    }

    /// Get the full path (export + subpath)
    pub fn full_path(&self) -> String {
        if self.subpath.is_empty() {
            self.export.clone()
        } else {
            format!("{}{}", self.export, self.subpath)
        }
    }

    /// Get the path to start walking from (within the mounted export)
    pub fn walk_start_path(&self) -> String {
        if self.subpath.is_empty() {
            "/".to_string()
        } else {
            self.subpath.clone()
        }
    }

    /// Format as a display string
    pub fn to_display_string(&self) -> String {
        match self.port {
            Some(p) => format!("nfs://{}:{}{}", self.server, p, self.full_path()),
            None => format!("nfs://{}{}", self.server, self.full_path()),
        }
    }
}

impl CliArgs {
    /// Load settings from config file (with env overrides)
    pub fn load_settings(&self) -> Settings {
        // Load from specified config file or default locations
        let mut settings = match &self.config {
            Some(path) => {
                match Settings::from_file(path) {
                    Ok(s) => {
                        tracing::info!("Loaded config from {}", path.display());
                        s
                    }
                    Err(e) => {
                        tracing::warn!("Failed to load {}: {}, using defaults", path.display(), e);
                        Settings::default()
                    }
                }
            }
            None => Settings::load(), // Try default locations
        };

        // Apply environment variable overrides
        settings.merge_env();

        settings
    }

    /// Build KafkaConfig from CLI args, with settings as defaults
    pub fn kafka_config(&self, settings: &Settings) -> KafkaConfig {
        // Start with settings-based config
        let mut config = KafkaConfig::from_settings(&settings.kafka);

        // Override with CLI args if provided
        if let Some(ref brokers) = self.kafka_brokers {
            config.brokers = brokers.clone();
        }
        if let Some(ref group_id) = self.kafka_group_id {
            config.group_id = group_id.clone();
        }
        if let Some(ref protocol) = self.kafka_security_protocol {
            config.security_protocol = Some(protocol.clone());
        }
        if let Some(ref mechanism) = self.kafka_sasl_mechanism {
            config.sasl_mechanism = Some(mechanism.clone());
        }
        if let Some(ref username) = self.kafka_sasl_username {
            config.sasl_username = Some(username.clone());
        }
        if let Some(ref ca_location) = self.kafka_ssl_ca_location {
            config.ssl_ca_location = Some(ca_location.clone());
        }
        if let Some(ref prefix) = self.kafka_topic_prefix {
            config.topic_prefix = Some(prefix.clone());
        }

        // SASL password from environment (highest priority)
        if let Ok(password) = std::env::var("KAFKA_SASL_PASSWORD") {
            config.sasl_password = Some(password);
        }

        config
    }

    /// Build KafkaConfig using default settings (convenience method)
    pub fn kafka_config_default(&self) -> KafkaConfig {
        let settings = self.load_settings();
        self.kafka_config(&settings)
    }
}

/// Parse a human-readable size string (e.g., "2TB", "500GB")
pub fn parse_size(s: &str) -> Result<u64, ConfigError> {
    let s = s.trim().to_uppercase();

    let (num_str, multiplier) = if s.ends_with("TB") {
        (&s[..s.len() - 2], 1024u64 * 1024 * 1024 * 1024)
    } else if s.ends_with("TIB") {
        (&s[..s.len() - 3], 1024u64 * 1024 * 1024 * 1024)
    } else if s.ends_with("GB") {
        (&s[..s.len() - 2], 1024u64 * 1024 * 1024)
    } else if s.ends_with("GIB") {
        (&s[..s.len() - 3], 1024u64 * 1024 * 1024)
    } else if s.ends_with("MB") {
        (&s[..s.len() - 2], 1024u64 * 1024)
    } else if s.ends_with("MIB") {
        (&s[..s.len() - 3], 1024u64 * 1024)
    } else if s.ends_with("KB") {
        (&s[..s.len() - 2], 1024u64)
    } else if s.ends_with("KIB") {
        (&s[..s.len() - 3], 1024u64)
    } else if s.ends_with("B") {
        (&s[..s.len() - 1], 1u64)
    } else {
        // Assume bytes if no unit
        (s.as_str(), 1u64)
    };

    let num: u64 = num_str.trim().parse().map_err(|_| ConfigError::InvalidSize {
        value: s.clone(),
        reason: "Invalid number".into(),
    })?;

    Ok(num * multiplier)
}

/// Discovery phase configuration
#[derive(Debug, Clone)]
pub struct DiscoveryConfig {
    pub nfs_url: NfsUrl,
    pub workers: usize,
    pub max_paths: usize,
    pub max_bytes: u64,
    pub max_depth: Option<u32>,
    pub exclude_patterns: Vec<Regex>,
    pub timeout: Duration,
    pub retries: u32,
    pub idle_timeout: Duration,
    pub kafka: KafkaConfig,
}

impl DiscoveryConfig {
    /// Create from CLI args with settings as defaults
    pub fn from_args(
        args: &CliArgs,
        settings: &Settings,
        nfs_url: &str,
        workers: usize,
        max_paths: Option<usize>,
        max_size: Option<&str>,
        max_depth: Option<u32>,
        exclude_patterns: &[String],
        timeout: Option<u32>,
        retries: Option<u32>,
        idle_timeout: Option<u64>,
    ) -> Result<Self, ConfigError> {
        let nfs_url = NfsUrl::parse(nfs_url).map_err(|e| ConfigError::MissingRequired(e.to_string()))?;

        if workers == 0 || workers > MAX_WORKERS {
            return Err(ConfigError::InvalidWorkerCount {
                count: workers,
                max: MAX_WORKERS,
            });
        }

        // Use CLI args or fall back to settings
        let max_paths = max_paths.unwrap_or(settings.discovery.max_paths_per_bundle);
        let max_size = max_size.unwrap_or(&settings.discovery.max_bytes_per_bundle);
        let timeout = timeout.unwrap_or(settings.nfs.timeout_secs);
        let retries = retries.unwrap_or(settings.nfs.retries);
        let idle_timeout = idle_timeout.unwrap_or(settings.discovery.idle_timeout_secs);

        let max_bytes = parse_size(max_size)?;

        let exclude_patterns = exclude_patterns
            .iter()
            .map(|p| {
                Regex::new(p).map_err(|e| ConfigError::InvalidExcludePattern {
                    pattern: p.clone(),
                    reason: e.to_string(),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self {
            nfs_url,
            workers,
            max_paths,
            max_bytes,
            max_depth,
            exclude_patterns,
            timeout: Duration::from_secs(timeout as u64),
            retries,
            idle_timeout: Duration::from_secs(idle_timeout),
            kafka: args.kafka_config(settings),
        })
    }

    /// Check if a path should be excluded
    pub fn is_excluded(&self, path: &str) -> bool {
        self.exclude_patterns.iter().any(|re| re.is_match(path))
    }
}

/// Processing phase configuration
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub workers: usize,
    pub vastdb_endpoint: String,
    pub vastdb_access_key: String,
    pub vastdb_database: String,
    pub vastdb_table: String,
    pub max_retries: u32,
    pub retry_backoff: Duration,
    pub max_in_flight: usize,
    pub continuous: bool,
    pub kafka: KafkaConfig,
}

impl WorkerConfig {
    /// Create from CLI args with settings as defaults
    pub fn from_args(
        args: &CliArgs,
        settings: &Settings,
        workers: usize,
        vastdb_endpoint: Option<&str>,
        vastdb_access_key: Option<&str>,
        vastdb_database: Option<&str>,
        vastdb_table: Option<&str>,
        max_retries: Option<u32>,
        retry_backoff_ms: Option<u64>,
        max_in_flight: Option<usize>,
        continuous: bool,
    ) -> Result<Self, ConfigError> {
        if workers == 0 || workers > MAX_WORKERS {
            return Err(ConfigError::InvalidWorkerCount {
                count: workers,
                max: MAX_WORKERS,
            });
        }

        // Use CLI args, then settings, then error for required fields
        let vastdb_endpoint = vastdb_endpoint
            .map(|s| s.to_string())
            .or_else(|| settings.vastdb.endpoint.clone())
            .ok_or_else(|| ConfigError::MissingRequired("VAST DB endpoint required".into()))?;

        let vastdb_access_key = vastdb_access_key
            .map(|s| s.to_string())
            .or_else(|| settings.vastdb.access_key.clone())
            .ok_or_else(|| ConfigError::MissingRequired("VAST DB access key required".into()))?;

        let vastdb_database = vastdb_database
            .map(|s| s.to_string())
            .or_else(|| settings.vastdb.database.clone())
            .ok_or_else(|| ConfigError::MissingRequired("VAST DB database required".into()))?;

        let vastdb_table = vastdb_table
            .map(|s| s.to_string())
            .or_else(|| settings.vastdb.table.clone())
            .ok_or_else(|| ConfigError::MissingRequired("VAST DB table required".into()))?;

        // Use CLI args or fall back to settings for optional fields
        let max_retries = max_retries.unwrap_or(settings.worker.max_retries);
        let retry_backoff_ms = retry_backoff_ms.unwrap_or(settings.worker.retry_backoff_ms);
        let max_in_flight = max_in_flight.unwrap_or(settings.worker.max_in_flight);

        Ok(Self {
            workers,
            vastdb_endpoint,
            vastdb_access_key,
            vastdb_database,
            vastdb_table,
            max_retries,
            retry_backoff: Duration::from_millis(retry_backoff_ms),
            max_in_flight,
            continuous,
            kafka: args.kafka_config(settings),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_nfs_url() {
        let url = NfsUrl::parse("nfs://server.local/export").unwrap();
        assert_eq!(url.server, "server.local");
        assert_eq!(url.export, "/export");
        assert!(url.subpath.is_empty());
    }

    #[test]
    fn test_parse_nfs_url_with_subpath() {
        let url = NfsUrl::parse("nfs://server/export/data/subdir").unwrap();
        assert_eq!(url.export, "/export");
        assert_eq!(url.subpath, "/data/subdir");
    }

    #[test]
    fn test_parse_size() {
        assert_eq!(parse_size("2TB").unwrap(), 2 * 1024 * 1024 * 1024 * 1024);
        assert_eq!(parse_size("500GB").unwrap(), 500 * 1024 * 1024 * 1024);
        assert_eq!(parse_size("100MB").unwrap(), 100 * 1024 * 1024);
        assert_eq!(parse_size("1024").unwrap(), 1024);
    }
}
