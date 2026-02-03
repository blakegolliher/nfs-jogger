# nfs-jogger

A distributed NFS filesystem walker designed for massive data migrations and indexing. It scales horizontally across multiple nodes using Apache Kafka for work coordination and supports writing results to VAST Database.

## Architecture

nfs-jogger uses a two-phase design:

**Phase 1: Discovery**
- Multiple discovery workers coordinate via Kafka directory queue
- Workers pull directories from queue, READDIRPLUS them, push child directories back
- File entries are accumulated into bundles and published to bundle topic
- Automatically scales across nodes with no manual partitioning required

**Phase 2: Processing**
- Workers pull bundles from Kafka
- Process each path in the bundle (stat, read metadata, etc.)
- Write results to VAST Database (via Python vastdb module)
- Acknowledge completed bundles

## Build Requirements

1. **libnfs** - NFS client library
   ```bash
   # Ubuntu/Debian
   apt-get install libnfs-dev

   # Rocky/RHEL
   dnf install libnfs-devel
   ```

2. **librdkafka** - Built automatically via cmake-build feature

3. **Python 3.10+** with vastdb module
   ```bash
   pip install vastdb pyarrow
   ```

## Building

```bash
cargo build --release
```

## Usage

### Discovery - scan filesystem and create bundles

```bash
nfs-jogger discover nfs://server/export \
    --kafka-brokers kafka1:9092,kafka2:9092 \
    --max-paths 2000 \
    --max-size 2TB \
    --workers 16 \
    --exclude '.snapshot'
```

### Worker - process bundles and write to VAST DB

```bash
nfs-jogger work \
    --kafka-brokers kafka1:9092,kafka2:9092 \
    --kafka-group-id nfs-jogger-workers \
    --vastdb-endpoint https://vastdb.example.com \
    --vastdb-database mydb \
    --vastdb-table filesystem_scan \
    --workers 8 \
    --continuous
```

### Status - check queue and worker status

```bash
nfs-jogger status --kafka-brokers kafka1:9092,kafka2:9092
```

## Configuration

Configuration can be provided via CLI flags, environment variables, or a TOML config file. See `nfs-jogger.toml.example` for all available options.

### Environment Variables

| Variable | Description |
|----------|-------------|
| `KAFKA_BROKERS` | Kafka broker addresses |
| `KAFKA_GROUP_ID` | Consumer group ID |
| `KAFKA_SASL_MECHANISM` | SASL auth mechanism |
| `KAFKA_SASL_USERNAME` | SASL username |
| `KAFKA_SASL_PASSWORD` | SASL password |
| `VASTDB_ENDPOINT` | VAST DB endpoint URL |
| `VASTDB_ACCESS_KEY` | VAST DB access key |
| `VASTDB_SECRET_KEY` | VAST DB secret key |
| `VASTDB_DATABASE` | Target database name |
| `VASTDB_TABLE` | Target table name |

## Kafka Topics

- `nfs-jogger-dirs` - Directory work queue for discovery coordination
- `nfs-jogger-bundles` - Bundle work queue for processing phase
- `nfs-jogger-dlq` - Dead-letter queue for failed bundles
- `nfs-jogger-discovery-heartbeat` - Worker heartbeat for coordination

## Multi-Node Deployment

For production deployments across multiple nodes, see [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).

Quick start:

```bash
# Build
cargo build --release

# Deploy to nodes
./deploy/deploy-cluster.sh node1 node2 node3

# Create topics (once)
nfs-jogger admin create-topics --partitions 16 --replication 3

# Start discovery on all nodes
nfs-jogger discover nfs://server/export --workers 4

# Start processing on all nodes
nfs-jogger work --workers 4 --continuous
```

## License

Apache-2.0
