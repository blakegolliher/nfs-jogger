# nfs-jogger Multi-Node Deployment Guide

This guide walks through deploying nfs-jogger across 3 nodes for distributed NFS scanning.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           Kafka Cluster                                  │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐                   │
│  │ nfs-jogger-  │  │ nfs-jogger-  │  │ nfs-jogger-  │                   │
│  │    dirs      │  │   bundles    │  │  heartbeat   │                   │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘                   │
└─────────┼─────────────────┼─────────────────┼───────────────────────────┘
          │                 │                 │
    ┌─────┴─────┬───────────┴─────┬───────────┴─────┐
    │           │                 │                 │
┌───▼───┐   ┌───▼───┐         ┌───▼───┐         ┌───▼───┐
│Node 1 │   │Node 2 │         │Node 1 │         │Node 2 │
│Discov.│   │Discov.│         │Worker │         │Worker │
└───┬───┘   └───┬───┘         └───┬───┘         └───┬───┘
    │           │                 │                 │
    └─────┬─────┘                 └────────┬────────┘
          │                                │
     ┌────▼────┐                    ┌──────▼──────┐
     │   NFS   │                    │  VAST DB    │
     │ Server  │                    │             │
     └─────────┘                    └─────────────┘
```

**Phase 1 (Discovery):** All nodes run discovery workers that:
- Pull directories from `nfs-jogger-dirs` topic
- Scan directories via NFS READDIRPLUS
- Push child directories back to the queue
- Bundle files and publish to `nfs-jogger-bundles`

**Phase 2 (Processing):** All nodes run processing workers that:
- Pull bundles from `nfs-jogger-bundles`
- Write metadata to VAST Database

## Prerequisites

### On All Nodes

1. **libnfs** - NFS client library
   ```bash
   # Ubuntu/Debian
   sudo apt-get install libnfs-dev

   # Rocky/RHEL
   sudo dnf install libnfs-devel
   ```

2. **Python 3.10+** with vastdb module
   ```bash
   pip3 install vastdb pyarrow
   ```

3. **Network access** to:
   - NFS server (TCP 2049)
   - Kafka brokers (TCP 9092 or your configured port)
   - VAST DB endpoint (HTTPS 443)

### Kafka Cluster

You need a Kafka cluster accessible from all nodes. This can be:
- VAST Data's built-in Kafka service
- A dedicated Kafka cluster
- A managed Kafka service (Confluent, AWS MSK, etc.)

## Step 1: Build the Binary

On your build machine (can be one of the 3 nodes):

```bash
# Clone and build
git clone https://github.com/blakegolliher/nfs-jogger.git
cd nfs-jogger
cargo build --release

# The binary is at target/release/nfs-jogger
```

## Step 2: Distribute Files

Copy to each node:

```bash
# Create directory structure on each node
ssh node1 "mkdir -p /opt/nfs-jogger/bin /opt/nfs-jogger/etc"
ssh node2 "mkdir -p /opt/nfs-jogger/bin /opt/nfs-jogger/etc"
ssh node3 "mkdir -p /opt/nfs-jogger/bin /opt/nfs-jogger/etc"

# Copy binary
for node in node1 node2 node3; do
  scp target/release/nfs-jogger ${node}:/opt/nfs-jogger/bin/
done

# Copy Python module
for node in node1 node2 node3; do
  scp -r python ${node}:/opt/nfs-jogger/
done

# Copy config template
for node in node1 node2 node3; do
  scp nfs-jogger.toml.example ${node}:/opt/nfs-jogger/etc/nfs-jogger.toml
done
```

## Step 3: Configure Each Node

Edit `/opt/nfs-jogger/etc/nfs-jogger.toml` on each node:

```toml
# Kafka Configuration
[kafka]
brokers = "kafka1.example.com:9092,kafka2.example.com:9092,kafka3.example.com:9092"
group_id = "nfs-jogger"

# For authenticated Kafka (VAST Kafka service)
security_protocol = "SASL_SSL"
sasl_mechanism = "SCRAM-SHA-256"
sasl_username = "your-username"
# Password from environment: KAFKA_SASL_PASSWORD

# SSL CA cert if using self-signed
# ssl_ca_location = "/etc/ssl/certs/kafka-ca.pem"

# VAST DB Configuration
[vastdb]
endpoint = "https://vastdb.example.com"
access_key = "your-access-key"
# Secret key from environment: VASTDB_SECRET_KEY
database = "nfs_scan"
table = "filesystem"

# Discovery Settings
[discovery]
max_paths = 2000
max_bytes = "2TB"
idle_timeout_secs = 30
heartbeat_interval_secs = 5

# NFS Settings
[nfs]
timeout_secs = 30
retries = 3
```

## Step 4: Set Environment Variables

Create `/opt/nfs-jogger/etc/nfs-jogger.env` on each node:

```bash
# Kafka credentials (if using SASL auth)
KAFKA_SASL_PASSWORD=your-kafka-password

# VAST DB credentials
VASTDB_SECRET_KEY=your-vastdb-secret-key

# Python path for vastdb_writer module
PYTHONPATH=/opt/nfs-jogger/python
```

## Step 5: Create Kafka Topics

Run once from any node:

```bash
source /opt/nfs-jogger/etc/nfs-jogger.env
/opt/nfs-jogger/bin/nfs-jogger \
  --config /opt/nfs-jogger/etc/nfs-jogger.toml \
  admin create-topics \
  --partitions 16 \
  --replication 3
```

This creates:
- `nfs-jogger-dirs` (16 partitions) - directory work queue
- `nfs-jogger-bundles` (16 partitions) - file bundle queue
- `nfs-jogger-heartbeat` (1 partition) - worker coordination
- `nfs-jogger-dlq` (16 partitions) - dead letter queue

**Partition count guidance:**
- Use at least as many partitions as total discovery workers across all nodes
- 16 partitions works well for up to 16 concurrent workers
- More partitions = more parallelism but more overhead

## Step 6: Install Systemd Services (Optional)

Copy the service files to each node:

```bash
for node in node1 node2 node3; do
  scp deploy/nfs-jogger-discover.service ${node}:/etc/systemd/system/
  scp deploy/nfs-jogger-work.service ${node}:/etc/systemd/system/
  ssh ${node} "systemctl daemon-reload"
done
```

## Step 7: Run Discovery Phase

### Option A: Manual Run (Recommended for First Time)

Start discovery on all nodes simultaneously:

```bash
# On node1
source /opt/nfs-jogger/etc/nfs-jogger.env
/opt/nfs-jogger/bin/nfs-jogger \
  --config /opt/nfs-jogger/etc/nfs-jogger.toml \
  discover nfs://nfs-server.example.com/export \
  --workers 4

# On node2
source /opt/nfs-jogger/etc/nfs-jogger.env
/opt/nfs-jogger/bin/nfs-jogger \
  --config /opt/nfs-jogger/etc/nfs-jogger.toml \
  discover nfs://nfs-server.example.com/export \
  --workers 4

# On node3
source /opt/nfs-jogger/etc/nfs-jogger.env
/opt/nfs-jogger/bin/nfs-jogger \
  --config /opt/nfs-jogger/etc/nfs-jogger.toml \
  discover nfs://nfs-server.example.com/export \
  --workers 4
```

**Important:** Only ONE node should seed the queue (the first `discover` command seeds the root directory). Subsequent workers join the existing discovery.

For large filesystems, you can scale workers per node:
- 4-8 workers per node for fast networks
- 2-4 workers for slower networks or high-latency NFS

### Option B: Using Systemd

Edit the service file to set your NFS URL, then:

```bash
# On all nodes
sudo systemctl start nfs-jogger-discover
sudo journalctl -fu nfs-jogger-discover
```

## Step 8: Monitor Discovery Progress

From any node:

```bash
/opt/nfs-jogger/bin/nfs-jogger \
  --config /opt/nfs-jogger/etc/nfs-jogger.toml \
  status
```

Output:
```
nfs-jogger Status
==================
Brokers: kafka1:9092,kafka2:9092

Topics:
  Directory Queue (nfs-jogger-dirs) - 16 partitions, ~1523 messages
  Bundle Queue (nfs-jogger-bundles) - 16 partitions, ~847 messages
  Heartbeat (nfs-jogger-heartbeat) - 1 partitions, ~36 messages
  Dead Letter Queue (nfs-jogger-dlq) - 16 partitions, ~0 messages

Consumer Groups:
  Discovery (nfs-jogger): lag = 1523
  Workers (nfs-jogger-workers): no committed offsets

Discovery Workers:
  a1b2c3d4 - PROCESSING (last seen 2.1s ago)
  e5f6g7h8 - IDLE (last seen 1.3s ago)
  i9j0k1l2 - PROCESSING (last seen 0.8s ago)

  Summary: 3 total, 1 idle, 2 processing
```

Discovery completes when:
- All workers show IDLE
- Directory Queue lag = 0
- This persists for 30 seconds (configurable idle_timeout)

## Step 9: Run Processing Phase

After discovery completes (or concurrently for streaming):

### Option A: Manual Run

```bash
# On all nodes
source /opt/nfs-jogger/etc/nfs-jogger.env
/opt/nfs-jogger/bin/nfs-jogger \
  --config /opt/nfs-jogger/etc/nfs-jogger.toml \
  work \
  --workers 4 \
  --continuous
```

The `--continuous` flag keeps workers running to process new bundles as they arrive.

### Option B: Using Systemd

```bash
# On all nodes
sudo systemctl start nfs-jogger-work
sudo journalctl -fu nfs-jogger-work
```

## Step 10: Verify Results

Query VAST DB to verify data:

```python
import vastdb

session = vastdb.connect(
    endpoint="https://vastdb.example.com",
    access_key="your-access-key",
    secret_key="your-secret-key"
)

with session.transaction() as tx:
    bucket = tx.bucket("nfs_scan")
    table = bucket.table("filesystem")

    # Count total entries
    result = table.select().read_all()
    print(f"Total entries: {len(result)}")

    # Sample some data
    sample = table.select().head(10).read_all()
    print(sample.to_pandas())
```

## Scaling Recommendations

### Small Filesystem (<10M files)
- 1-2 nodes
- 2-4 discovery workers per node
- 2-4 processing workers per node
- 8 Kafka partitions

### Medium Filesystem (10M-100M files)
- 3 nodes
- 4-8 discovery workers per node
- 4-8 processing workers per node
- 16 Kafka partitions

### Large Filesystem (>100M files)
- 5+ nodes
- 8-16 discovery workers per node
- 8-16 processing workers per node
- 32+ Kafka partitions

### Worker Tuning

**Discovery workers** are NFS-bound:
- More workers = more parallel READDIRPLUS operations
- Limited by NFS server capacity and network bandwidth
- Start with 4 per node, increase if NFS server has capacity

**Processing workers** are VAST DB-bound:
- More workers = more parallel writes
- Limited by VAST DB write throughput
- Start with 4 per node, increase based on write latency

## Troubleshooting

### Discovery Workers Not Terminating

Check if there's remaining lag:
```bash
nfs-jogger status
```

If lag is 0 but workers aren't terminating, check heartbeat topic:
- Workers may not be seeing each other's heartbeats
- Verify all nodes can reach the heartbeat topic

### High Error Count

Check logs for specific errors:
```bash
journalctl -u nfs-jogger-discover | grep -i error
```

Common issues:
- **NFS timeouts:** Increase `--timeout` or reduce workers
- **Permission denied:** Verify NFS export permissions
- **Stale file handle:** Normal for changing filesystems, logged and skipped

### VAST DB Write Failures

Check Python module is accessible:
```bash
PYTHONPATH=/opt/nfs-jogger/python python3 -c "import nfs_jogger.vastdb_writer"
```

Verify credentials:
```bash
python3 -c "
import vastdb
s = vastdb.connect('https://...', 'key', 'secret')
print('Connected!')
"
```

### Kafka Connection Issues

Test connectivity:
```bash
# Using kafkacat/kcat
kcat -b kafka1:9092 -L
```

For SASL auth issues, verify credentials and mechanism match the broker config.

## Cleanup

### Reset All Queues (Start Fresh)

```bash
nfs-jogger admin reset --confirm
nfs-jogger admin create-topics --partitions 16 --replication 3
```

### Remove a Completed Scan

The VAST DB table can be truncated or recreated for a fresh scan:

```python
import vastdb
# ... connect ...
with session.transaction() as tx:
    bucket = tx.bucket("nfs_scan")
    bucket.drop_table("filesystem")
```

## Security Notes

1. **Never put credentials in config files** - Use environment variables
2. **Use SASL_SSL for Kafka** if crossing network boundaries
3. **Restrict NFS exports** to only the worker nodes
4. **Use IAM/RBAC** for VAST DB access where possible
