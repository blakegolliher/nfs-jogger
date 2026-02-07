# Coordination Architecture Analysis: Kafka vs. Alternatives

## Problem Statement

nfs-jogger uses Kafka for **four distinct purposes**, each with fundamentally different
requirements. This document evaluates whether Kafka is the right tool for each, and where
a dedicated coordination service (etcd, etc.) would better serve the system.

---

## Current Kafka Usage Breakdown

### 1. Work Queue (dirs topic, bundles topic)

**What it does:** Distributes directory scan work and file bundles across workers.

**Requirements:**
- High throughput (millions of directory entries at scale)
- Durable — work must survive broker restarts
- Partition-based fan-out to N workers
- At-least-once delivery with manual offset commits
- Ordering within partitions (nice to have, not critical)

**Kafka fit: Excellent.** This is exactly what Kafka was designed for. The dirs topic
acts as a self-feeding work queue where discovery workers consume directories and produce
child directories. Kafka's partition model gives natural parallelism. At the "large" scale
(100M+ files), the dirs topic could see tens of millions of messages — well within Kafka's
sweet spot.

**Current bug:** Each worker creates a unique consumer group via the `group_id_suffix`
parameter (`scanner.rs:85`, `consumer.rs:24-26`), so every worker independently consumes
ALL messages. This is a usage bug, not a Kafka design problem. Removing the suffix and
sharing one consumer group would fix it.

### 2. Dead-Letter Queue (dlq topic)

**What it does:** Stores bundles that failed processing after all retries.

**Requirements:**
- Durable storage for failed items
- Low throughput (hopefully)
- Human-readable for manual review
- No real-time consumption requirements

**Kafka fit: Good.** The DLQ is a simple append-only log. Kafka works fine here.

### 3. Heartbeat / Worker State (heartbeat topic)

**What it does:** Workers publish their state (Initializing/Idle/Processing/ShuttingDown)
every 5 seconds. A monitor on each worker reads these heartbeats to detect when all
workers are idle.

**Requirements:**
- Low latency — state changes should be visible quickly
- Latest-value semantics — only the most recent heartbeat per worker matters
- Small message count (one per worker per interval)
- Ephemeral — heartbeats are irrelevant after the run completes

**Kafka fit: Poor.** Kafka is an append-only log. Every heartbeat is a new message.
To get the current state, the monitor must consume the stream from some offset and replay
to the latest. The `HeartbeatMonitor` creates a **new consumer group with a random UUID**
each time (`manager.rs:82`), so it starts from `auto.offset.reset=earliest` and must
consume the entire heartbeat history. On a long-running scan, that's thousands of stale
heartbeats to wade through before reaching current state.

The heartbeat topic is also single-partition (`main.rs:498`), which creates a bottleneck
at the broker level — all heartbeat writes and reads go through one partition leader.

**What the system actually needs:** A key-value store where the key is `worker_id` and
the value is the latest state. Reads should return the current state, not a stream of
historical states. This is the textbook use case for etcd, Consul, or even Redis.

### 4. Termination Detection (implicit, via heartbeat + lag)

**What it does:** Detects when discovery is complete by checking: all workers idle AND
consumer lag is zero, sustained for 30 seconds.

**Requirements:**
- Consistent view of all workers' states
- Accurate consumer lag across all partitions
- Distributed consensus — all workers should agree on termination

**Kafka fit: Poor.** The current implementation has several race conditions:

1. **Partial worker visibility.** Each `HeartbeatMonitor` creates its own consumer group
   and may not have seen all workers' heartbeats yet. A worker that starts later might
   conclude termination based on only seeing 2 of 5 workers.

2. **Lag measurement is local.** `get_lag()` (`consumer.rs:94-145`) only checks partitions
   assigned to the calling consumer. With the per-worker consumer group bug, each worker
   sees all partitions. But if fixed to use shared groups, a worker would only see lag for
   its assigned partitions and could falsely report zero lag while other partitions have work.

3. **Transient zero-lag window.** Between a worker finishing a directory scan and producing
   child entries, lag can transiently hit zero. The 30s stability window mitigates but
   doesn't eliminate this — a slow NFS mount or a directory with millions of entries could
   keep a worker busy for longer than 30s without producing new messages.

**What the system actually needs:** A distributed barrier or consensus protocol. etcd
provides this naturally via watches and compare-and-swap operations.

---

## Evaluation: What Should Stay on Kafka, What Should Move

| Concern | Current | Kafka Fit | Better Alternative |
|---------|---------|-----------|-------------------|
| Work distribution (dirs, bundles) | Kafka topic | Excellent | Keep Kafka |
| Dead-letter queue | Kafka topic | Good | Keep Kafka |
| Worker state tracking | Kafka heartbeat topic | Poor | etcd / Consul / Redis |
| Termination detection | Kafka lag + heartbeats | Poor | etcd / distributed barrier |
| Visited-inode tracking | Per-worker HashSet | N/A (not on Kafka) | etcd / Redis / Bloom filter |

---

## Alternative: etcd for Coordination

### What etcd provides

etcd is a distributed key-value store built on Raft consensus. It provides:
- **Strongly consistent reads/writes** — linearizable by default
- **Leases with TTL** — keys auto-expire when a client disconnects (perfect for worker liveness)
- **Watch API** — efficient push notifications on key changes
- **Transactions (compare-and-swap)** — atomic read-modify-write operations
- **Small, focused scope** — designed for coordination metadata, not data storage

### How etcd would solve each problem

#### Worker Registration and Liveness

```
/nfs-jogger/workers/{worker-id} → {"state": "processing", "partition": 3}
```

Each worker creates a key with a **lease** (e.g., 15-second TTL). The worker refreshes
the lease via keepalive every 5 seconds. If a worker crashes, its key automatically
disappears after the TTL expires. No stale-threshold heuristic needed.

Any worker (or coordinator) can read all keys under `/nfs-jogger/workers/` to get a
consistent snapshot of every active worker. This is O(1) for "get current state" vs.
O(messages) for the Kafka replay approach.

#### Termination Detection

```
/nfs-jogger/termination/ready/{worker-id} → "true"  (set when idle + local lag = 0)
```

Use an etcd **transaction** as a distributed barrier:
1. Each worker writes its "ready" key when it's idle and sees zero local lag
2. A watcher counts ready keys vs. registered workers
3. When `ready_count == worker_count` and that condition persists for the stability
   window, termination is triggered
4. etcd's strong consistency guarantees no split-brain: either the condition is met
   globally or it isn't

Alternatively, use etcd's **election API** to elect a single termination coordinator
that makes the decision, avoiding the redundant per-worker termination detection.

#### Visited-Inode Tracking (Global Deduplication)

```
/nfs-jogger/visited/{server}/{inode} → ""
```

Workers use compare-and-swap: "create this key only if it doesn't exist." If the
create succeeds, the worker owns that inode and should scan it. If it fails (key
already exists), another worker already claimed it — skip.

**Caveat:** etcd recommends keeping total store size under ~8 GB and is designed for
low-write-volume coordination data. For a filesystem with hundreds of millions of
directories, storing every visited inode in etcd would be a poor fit. In that case:

- **Redis** with a Bloom filter or HyperLogLog would handle high-cardinality dedup
- **A shared Bloom filter** stored in etcd (periodically synced) would be a compromise
- **Kafka's log compaction** on a dedicated "visited" topic could work, but adds latency

#### Configuration and Run Parameters

```
/nfs-jogger/config/run-id → "abc123"
/nfs-jogger/config/nfs-url → "nfs://server/export"
/nfs-jogger/config/max-depth → "10"
```

etcd becomes the single source of truth for the current run's parameters, ensuring
all workers operate with identical configuration even if they start at different times.

### etcd Concerns

| Concern | Impact | Mitigation |
|---------|--------|------------|
| Additional infrastructure | Must deploy/manage an etcd cluster | Often already available in k8s environments |
| Storage limits (~8 GB) | Can't store millions of visited inodes | Use Redis or Bloom filters for high-cardinality sets |
| Not a work queue | Can't replace Kafka for dirs/bundles | Keep Kafka for work distribution |
| Latency on writes | Higher per-write latency than Kafka | Volume is low (heartbeats, state changes) |

---

## Alternative: Redis for Coordination

Redis is worth considering as a lighter-weight option, especially if etcd's strong
consistency guarantees aren't strictly needed.

### Advantages over etcd

- **SET with EX (TTL)** for worker liveness — simpler than etcd leases
- **Bloom filters** (via RedisBloom) for visited-inode tracking at scale
- **Pub/Sub** for real-time worker state notifications
- **Lua scripting** for atomic check-and-set operations
- **Higher write throughput** than etcd — better for visited-inode tracking
- **Simpler operations** — single binary, no Raft cluster to manage

### Disadvantages vs. etcd

- **Weaker consistency** — async replication by default, can lose writes on failover
- **No linearizable reads** — stale reads possible in replica setups
- **No built-in distributed transactions** — Lua scripts are single-node

### Redis would work well for

- Visited-inode tracking (Bloom filter or simple SET with millions of keys)
- Worker liveness (SET with TTL)
- Termination detection (poll worker keys, count idle)

### Redis would be risky for

- Any scenario requiring strong consistency guarantees across multiple nodes
  (though for this use case, occasional duplicate scans are tolerable)

---

## Recommended Architecture

### Tier 1: Fix Kafka usage (immediate, no new infrastructure)

These changes fix the most critical issues without adding dependencies:

1. **Share consumer groups.** Remove the `group_id_suffix` from `DirConsumer` and
   `BundleConsumer`. All discovery workers should use the same group ID so Kafka
   partitions work is across them. Same for processing workers.

2. **Compute global lag correctly.** After fixing consumer groups, each worker only
   sees its assigned partitions. The termination detector needs to aggregate lag
   across all workers, not just locally. Use Kafka AdminClient to query committed
   offsets for the entire consumer group, or have each worker report its lag and
   aggregate via the heartbeat mechanism.

3. **Use Kafka log compaction on heartbeat topic.** Set `cleanup.policy=compact` on
   the heartbeat topic with `worker_id` as the message key. This ensures the topic
   retains only the latest heartbeat per worker, making monitor startup fast
   regardless of run duration.

4. **Guard against DLQ send failure.** Don't commit the bundle offset if the DLQ
   send fails. Let Kafka redeliver the bundle instead of losing it.

### Tier 2: Add coordination layer (etcd or Redis)

If the system needs to scale beyond single-cluster deployments or needs stronger
coordination guarantees:

1. **etcd for worker registration and termination detection.** Replace the
   heartbeat topic entirely. Workers register with leases, termination is detected
   via consistent key queries.

2. **Redis for visited-inode deduplication.** Replace the per-worker `HashSet` with
   a shared Redis Bloom filter. Workers check before scanning and mark after
   scanning, providing global deduplication with sub-millisecond latency.

3. **Keep Kafka for work distribution and DLQ.** Kafka remains the backbone for
   high-throughput message passing.

### Tier 3: Full coordination service (if operating at extreme scale)

For 1B+ file deployments across many nodes:

1. **etcd for coordination** (worker lifecycle, run management, configuration)
2. **Redis for high-cardinality state** (visited inodes, per-directory locks)
3. **Kafka for work queues** (dirs, bundles, DLQ)
4. **Separate coordinator process** — instead of each worker independently running
   termination detection, elect a coordinator via etcd that monitors progress and
   signals shutdown to all workers.

---

## Summary

Kafka is the right choice for the core work queue (dirs and bundles topics). It is
the wrong choice for coordination concerns: worker liveness, termination detection,
and global state like visited inodes.

The most impactful immediate fix doesn't require new infrastructure at all — it's
fixing the consumer group ID to be shared across workers so Kafka's partition
assignment works as designed. That alone solves the duplicate-processing problem.

For coordination, etcd is the natural fit if strong consistency matters. Redis is
the pragmatic choice if the team wants minimal infrastructure and can tolerate
occasional duplicate scans. Either is a better fit than Kafka for ephemeral,
latest-value, low-volume state management.
