//! nfs-jogger CLI entry point
//!
//! This binary provides commands for:
//! - `discover`: Run discovery workers to scan NFS and produce bundles
//! - `work`: Run processing workers to consume bundles and write to VAST DB
//! - `status`: Show queue status and worker information
//! - `admin`: Administrative commands (create topics, reset queues)

use clap::Parser;
use nfs_jogger::config::{AdminAction, CliArgs, Command, DiscoveryConfig, WorkerConfig};
use nfs_jogger::discovery::{seed_discovery, DiscoveryWorker};
use nfs_jogger::error::Result;
use nfs_jogger::settings::Settings;
use nfs_jogger::worker::ProcessingWorker;
use std::time::Duration;
use tokio::signal;
use tokio::sync::watch;
use tracing::{error, info, warn, Level};

#[tokio::main]
async fn main() -> Result<()> {
    let args = CliArgs::parse();

    // Initialize logging
    init_logging(&args);

    // Load settings from config file and environment
    let settings = args.load_settings();

    // Run the appropriate command
    match &args.command {
        Command::Discover {
            nfs_url,
            workers,
            max_paths,
            max_size,
            max_depth,
            exclude_patterns,
            timeout,
            retries,
            idle_timeout,
        } => {
            let config = DiscoveryConfig::from_args(
                &args,
                &settings,
                nfs_url,
                *workers,
                Some(*max_paths),
                Some(max_size.as_str()),
                *max_depth,
                exclude_patterns,
                Some(*timeout),
                Some(*retries),
                Some(*idle_timeout),
            )?;

            run_discovery(config).await
        }

        Command::Work {
            workers,
            vastdb_endpoint,
            vastdb_access_key,
            vastdb_database,
            vastdb_table,
            max_retries,
            retry_backoff_ms,
            max_in_flight,
            continuous,
        } => {
            let config = WorkerConfig::from_args(
                &args,
                &settings,
                *workers,
                vastdb_endpoint.as_deref(),
                vastdb_access_key.as_deref(),
                vastdb_database.as_deref(),
                vastdb_table.as_deref(),
                *max_retries,
                *retry_backoff_ms,
                *max_in_flight,
                *continuous,
            )?;

            run_workers(config).await
        }

        Command::Status => run_status(&args, &settings).await,

        Command::Admin { action } => run_admin(&args, &settings, action).await,
    }
}

fn init_logging(args: &CliArgs) {
    let level = if args.verbose {
        Level::DEBUG
    } else {
        Level::INFO
    };

    let subscriber = tracing_subscriber::fmt()
        .with_max_level(level)
        .with_target(false)
        .with_thread_ids(false);

    if args.json_logs {
        subscriber.json().init();
    } else {
        subscriber.init();
    }
}

async fn run_discovery(config: DiscoveryConfig) -> Result<()> {
    info!(
        "Starting discovery phase for {}",
        config.nfs_url.to_display_string()
    );
    info!(
        "Workers: {}, Max paths/bundle: {}, Max size/bundle: {} bytes",
        config.workers, config.max_paths, config.max_bytes
    );

    // Create shutdown channel
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Seed the discovery queue with root directory
    seed_discovery(&config).await?;

    // Spawn workers using spawn_blocking since NfsConnection is not Send+Sync
    // Each worker runs on its own thread with its own NFS connection
    let mut handles = Vec::with_capacity(config.workers);

    for i in 0..config.workers {
        let worker_config = config.clone();
        let worker_shutdown = shutdown_rx.clone();

        let handle = tokio::task::spawn_blocking(move || {
            // Create a new runtime for this blocking task
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Failed to create worker runtime");

            let worker = DiscoveryWorker::new(worker_config, worker_shutdown);

            rt.block_on(async move {
                match worker.run().await {
                    Ok(stats) => {
                        info!("Worker {} completed: {:?}", i, stats);
                        Ok(stats)
                    }
                    Err(e) => {
                        error!("Worker {} failed: {}", i, e);
                        Err(e)
                    }
                }
            })
        });
        handles.push(handle);
    }

    // Wait for shutdown signal
    let shutdown_handle = tokio::spawn(async move {
        let _ = signal::ctrl_c().await;
        info!("Received Ctrl+C, initiating graceful shutdown...");
        let _ = shutdown_tx.send(true);
    });

    // Wait for all workers to complete
    for handle in handles {
        let _ = handle.await;
    }

    shutdown_handle.abort();

    info!("Discovery phase complete");
    Ok(())
}

async fn run_workers(config: WorkerConfig) -> Result<()> {
    info!("Starting processing phase");
    info!(
        "Workers: {}, VAST DB: {}/{}",
        config.workers, config.vastdb_database, config.vastdb_table
    );

    // Create shutdown channel
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Spawn workers
    let mut handles = Vec::with_capacity(config.workers);

    for i in 0..config.workers {
        let worker = ProcessingWorker::new(config.clone(), shutdown_rx.clone());
        let handle = tokio::spawn(async move {
            match worker.run().await {
                Ok(stats) => {
                    info!("Worker {} completed: {:?}", i, stats);
                    Ok(stats)
                }
                Err(e) => {
                    error!("Worker {} failed: {}", i, e);
                    Err(e)
                }
            }
        });
        handles.push(handle);
    }

    // Wait for shutdown signal in a separate task
    let shutdown_handle = tokio::spawn(async move {
        let _ = signal::ctrl_c().await;
        info!("Received Ctrl+C, initiating graceful shutdown...");
        let _ = shutdown_tx.send(true);
    });

    // Wait for all workers to complete
    for handle in handles {
        let _ = handle.await;
    }

    shutdown_handle.abort();

    info!("Processing phase complete");
    Ok(())
}

async fn run_status(args: &CliArgs, settings: &Settings) -> Result<()> {
    use nfs_jogger::bundle::WorkerState;
    use nfs_jogger::coordinator::HeartbeatMonitor;
    use rdkafka::admin::AdminClient;
    use rdkafka::client::DefaultClientContext;
    use rdkafka::config::ClientConfig;
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let kafka_config = args.kafka_config(settings);

    println!("nfs-jogger Status");
    println!("==================");
    println!("Brokers: {}", kafka_config.brokers);

    // Create admin client for metadata
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &kafka_config.brokers);

    if let Some(ref protocol) = kafka_config.security_protocol {
        client_config.set("security.protocol", protocol);
    }
    if let Some(ref mechanism) = kafka_config.sasl_mechanism {
        client_config.set("sasl.mechanism", mechanism);
        if let Some(ref username) = kafka_config.sasl_username {
            client_config.set("sasl.username", username);
        }
        if let Some(ref password) = kafka_config.sasl_password {
            client_config.set("sasl.password", password);
        }
    }
    if let Some(ref ca) = kafka_config.ssl_ca_location {
        client_config.set("ssl.ca.location", ca);
    }

    let admin: AdminClient<DefaultClientContext> = client_config
        .clone()
        .create()
        .map_err(|e| nfs_jogger::KafkaError::Connection {
            brokers: kafka_config.brokers.clone(),
            reason: e.to_string(),
        })?;

    // Get topic metadata
    let timeout = Duration::from_secs(10);
    let metadata = admin
        .inner()
        .fetch_metadata(None, timeout)
        .map_err(|e| nfs_jogger::KafkaError::Connection {
            brokers: kafka_config.brokers.clone(),
            reason: e.to_string(),
        })?;

    // Topics we care about
    let dirs_topic = kafka_config.dirs_topic();
    let bundles_topic = kafka_config.bundles_topic();
    let heartbeat_topic = kafka_config.heartbeat_topic();
    let dlq_topic = kafka_config.dlq_topic();

    println!("\nTopics:");

    // Helper to get topic message count
    fn get_topic_message_count(
        consumer: &BaseConsumer,
        metadata: &rdkafka::metadata::Metadata,
        topic_name: &str,
    ) -> Option<i64> {
        let topic = metadata.topics().iter().find(|t| t.name() == topic_name)?;
        let mut total = 0i64;

        for partition in topic.partitions() {
            if let Ok((low, high)) = consumer.fetch_watermarks(topic_name, partition.id(), Duration::from_secs(5)) {
                total += high - low;
            }
        }
        Some(total)
    }

    // Create a consumer for watermark queries
    let consumer: BaseConsumer = client_config
        .clone()
        .set("group.id", "nfs-jogger-status-temp")
        .create()
        .map_err(|e| nfs_jogger::KafkaError::Connection {
            brokers: kafka_config.brokers.clone(),
            reason: e.to_string(),
        })?;

    // Display each topic
    for (topic_name, label) in [
        (&dirs_topic, "Directory Queue"),
        (&bundles_topic, "Bundle Queue"),
        (&heartbeat_topic, "Heartbeat"),
        (&dlq_topic, "Dead Letter Queue"),
    ] {
        if let Some(topic) = metadata.topics().iter().find(|t| t.name() == *topic_name) {
            let msg_count = get_topic_message_count(&consumer, &metadata, topic_name)
                .map(|c| c.to_string())
                .unwrap_or_else(|| "?".to_string());
            println!(
                "  {} ({}) - {} partitions, ~{} messages",
                label,
                topic.name(),
                topic.partitions().len(),
                msg_count
            );
        } else {
            println!("  {} ({}) - NOT FOUND", label, topic_name);
        }
    }

    // Get consumer group lag for discovery workers
    println!("\nConsumer Groups:");

    // Discovery consumer group lag
    let discovery_group = kafka_config.group_id.clone();
    match get_consumer_group_lag(&client_config, &metadata, &dirs_topic, &discovery_group) {
        Ok(lag) => println!("  Discovery ({}): lag = {}", discovery_group, lag),
        Err(_) => println!("  Discovery ({}): no committed offsets", discovery_group),
    }

    // Worker consumer group lag
    let worker_group = format!("{}-workers", kafka_config.group_id);
    match get_consumer_group_lag(&client_config, &metadata, &bundles_topic, &worker_group) {
        Ok(lag) => println!("  Workers ({}): lag = {}", worker_group, lag),
        Err(_) => println!("  Workers ({}): no committed offsets", worker_group),
    }

    // Read heartbeats to show active workers
    println!("\nDiscovery Workers:");

    let stale_threshold = Duration::from_secs(30);
    match HeartbeatMonitor::new(&kafka_config, stale_threshold).await {
        Ok(mut monitor) => {
            // Poll a few times to collect heartbeats
            for _ in 0..10 {
                let _ = monitor.poll().await;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            let workers = monitor.get_worker_states();
            if workers.is_empty() {
                println!("  No active workers detected");
            } else {
                for (worker_id, state, last_seen) in workers {
                    let state_str = match state {
                        WorkerState::Initializing => "INIT",
                        WorkerState::Idle => "IDLE",
                        WorkerState::Processing => "PROCESSING",
                        WorkerState::ShuttingDown => "SHUTDOWN",
                    };
                    println!(
                        "  {} - {} (last seen {:.1}s ago)",
                        &worker_id[..8], // Truncate UUID for display
                        state_str,
                        last_seen.as_secs_f64()
                    );
                }
                println!("\n  Summary: {} total, {} idle, {} processing",
                    monitor.worker_count(),
                    monitor.idle_count(),
                    monitor.processing_count()
                );
            }
        }
        Err(e) => {
            println!("  Unable to read heartbeats: {}", e);
        }
    }

    Ok(())
}

/// Get consumer group lag for a topic
fn get_consumer_group_lag(
    base_config: &rdkafka::config::ClientConfig,
    metadata: &rdkafka::metadata::Metadata,
    topic_name: &str,
    group_id: &str,
) -> std::result::Result<i64, String> {
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let topic = metadata
        .topics()
        .iter()
        .find(|t| t.name() == topic_name)
        .ok_or_else(|| "Topic not found".to_string())?;

    // Create a consumer with the specific group ID to query its committed offsets
    let consumer: BaseConsumer = base_config
        .clone()
        .set("group.id", group_id)
        .create()
        .map_err(|e| e.to_string())?;

    let mut total_lag = 0i64;
    let mut has_committed = false;

    for partition in topic.partitions() {
        // Get high watermark (latest offset)
        let (_, high) = consumer
            .fetch_watermarks(topic_name, partition.id(), Duration::from_secs(5))
            .map_err(|e| e.to_string())?;

        // Get committed offset for this partition
        let mut tpl = rdkafka::topic_partition_list::TopicPartitionList::new();
        tpl.add_partition(topic_name, partition.id());

        if let Ok(committed) = consumer.committed_offsets(tpl, Duration::from_secs(5)) {
            if let Some(elem) = committed.elements().first() {
                if let rdkafka::Offset::Offset(offset) = elem.offset() {
                    has_committed = true;
                    total_lag += high - offset;
                }
            }
        }
    }

    if has_committed {
        Ok(total_lag)
    } else {
        Err("No committed offsets".to_string())
    }
}

async fn run_admin(args: &CliArgs, settings: &Settings, action: &AdminAction) -> Result<()> {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::config::ClientConfig;

    let kafka_config = args.kafka_config(settings);

    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", &kafka_config.brokers);

    if let Some(ref protocol) = kafka_config.security_protocol {
        client_config.set("security.protocol", protocol);
    }

    let admin: AdminClient<DefaultClientContext> = client_config
        .create()
        .map_err(|e| nfs_jogger::KafkaError::Connection {
            brokers: kafka_config.brokers.clone(),
            reason: e.to_string(),
        })?;

    match action {
        AdminAction::CreateTopics {
            partitions,
            replication,
        } => {
            info!("Creating Kafka topics...");

            let dirs_topic = kafka_config.dirs_topic();
            let bundles_topic = kafka_config.bundles_topic();
            let heartbeat_topic = kafka_config.heartbeat_topic();
            let dlq_topic = kafka_config.dlq_topic();

            let topics = vec![
                NewTopic::new(
                    &dirs_topic,
                    *partitions,
                    TopicReplication::Fixed(*replication),
                ),
                NewTopic::new(
                    &bundles_topic,
                    *partitions,
                    TopicReplication::Fixed(*replication),
                ),
                NewTopic::new(
                    &heartbeat_topic,
                    1, // Single partition for heartbeats
                    TopicReplication::Fixed(*replication),
                ),
                NewTopic::new(
                    &dlq_topic,
                    *partitions,
                    TopicReplication::Fixed(*replication),
                ),
            ];

            let opts = AdminOptions::new();

            let results = admin.create_topics(&topics, &opts).await.map_err(|e| {
                nfs_jogger::KafkaError::Connection {
                    brokers: kafka_config.brokers.clone(),
                    reason: e.to_string(),
                }
            })?;

            for result in results {
                match result {
                    Ok(topic) => info!("Created topic: {}", topic),
                    Err((topic, err)) => {
                        if err == rdkafka::types::RDKafkaErrorCode::TopicAlreadyExists {
                            info!("Topic already exists: {}", topic);
                        } else {
                            error!("Failed to create topic {}: {:?}", topic, err);
                        }
                    }
                }
            }

            info!("Topic creation complete");
        }

        AdminAction::Reset { confirm } => {
            if !confirm {
                error!("Reset requires --confirm flag");
                return Err(nfs_jogger::error::ConfigError::MissingRequired(
                    "--confirm flag required for reset".into(),
                )
                .into());
            }

            warn!("Resetting all queues - this will delete all pending work!");

            let topics: Vec<String> = vec![
                kafka_config.dirs_topic(),
                kafka_config.bundles_topic(),
                kafka_config.heartbeat_topic(),
                kafka_config.dlq_topic(),
            ];

            let topic_refs: Vec<&str> = topics.iter().map(|s| s.as_str()).collect();
            let opts = AdminOptions::new();

            let results = admin
                .delete_topics(&topic_refs, &opts)
                .await
                .map_err(|e| nfs_jogger::KafkaError::Connection {
                    brokers: kafka_config.brokers.clone(),
                    reason: e.to_string(),
                })?;

            for result in results {
                match result {
                    Ok(topic) => info!("Deleted topic: {}", topic),
                    Err((topic, err)) => {
                        warn!("Failed to delete topic {}: {:?}", topic, err);
                    }
                }
            }

            info!("Reset complete - run 'admin create-topics' to recreate");
        }
    }

    Ok(())
}
