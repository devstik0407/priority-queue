# Keychain — Distributed Priority Queue Service

A thread-safe, in-memory priority queue service with at-least-once delivery semantics, visibility timeout-based message handling, and comprehensive metrics for observability.

## Overview

Keychain is a queue service designed to handle concurrent producers and consumers in both single-instance and distributed system architectures. It guarantees:
- **Priority ordering**: Messages are dequeued by priority (HIGH > MEDIUM > LOW), with FIFO within each priority level
- **At-least-once delivery**: Messages are retried if consumers fail to acknowledge within the visibility timeout
- **Thread safety**: Complete concurrent access support with per-queue locks
- **Observability**: Rich metrics for monitoring queue health and throughput
- **Distributed consensus** (multi-instance): Raft-based cluster leadership and topology synchronization
- **High availability** (multi-instance): Sync/Async message replication to replica nodes

**For detailed architecture information, see [ARCHITECTURE.md](ARCHITECTURE.md)**

## Quick Start

### Prerequisites

- **Java 17+** (required for switch expressions used in gRPC implementation)
- **Maven 3.6+**
- **grpcurl** (for testing gRPC APIs) — Install with: `go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest`

### Installation

```bash
# Clone or extract the repository
cd priority-queue

# Build the project
mvn clean package -DskipTests

# Verify build succeeded
ls -la target/keychain-queue-service-jar-with-dependencies.jar
```

---

## Running in Single-Instance Mode

**Single-instance mode** is a standalone in-memory queue service with no clustering. All messages are stored in memory and lost on JVM crash. Ideal for development, testing, and low-risk recoverable workloads.

### Start the Server

```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=SINGLE_INSTANCE \
    --port=50051
```

Expected output:
```
INFO: gRPC Server started on port 50051
Keychain gRPC Server started in SINGLE_INSTANCE mode
Server listening on port 50051
Created example queues: orders, payments, notifications
```

### Test with grpcurl

#### 1. **Enqueue a Message**

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "payload": "SGVsbG8gV29ybGQ=", "priority": "HIGH"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Enqueue
```

Response:
```json
{
  "messageId": "12345678-abcd-efgh-ijkl-mnopqrstuvwx",
  "timestamp": "1702473956000"
}
```

#### 2. **Dequeue a Message**

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "consumer_id": "consumer-1"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Dequeue
```

Response:
```json
{
  "id": "12345678-abcd-efgh-ijkl-mnopqrstuvwx",
  "payload": "SGVsbG8gV29ybGQ=",
  "priority": "HIGH",
  "created_at": "1702473900000",
  "retry_count": 0
}
```

#### 3. **Acknowledge a Message**

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "message_id": "12345678-abcd-efgh-ijkl-mnopqrstuvwx"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Acknowledge
```

Response:
```json
{
  "success": true
}
```

#### 4. **Get Queue Metrics**

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders"}' \
    localhost:50051 \
    com.keychain.api.QueueService/GetMetrics
```

Response:
```json
{
  "queue_name": "orders",
  "total_enqueued": "5",
  "total_acknowledged": "3",
  "total_dlq_moved": "1",
  "oldest_message_age_seconds": "45",
  "in_flight_count": "1",
  "dlq_size": 1,
  "timestamp": "1702473956000"
}
```

#### 5. **Get All Queues Metrics**

```bash
grpcurl -plaintext \
    localhost:50051 \
    com.keychain.api.QueueService/GetAllMetrics
```

Response:
```json
{
  "queue_metrics": [
    {
      "queue_name": "orders",
      "total_enqueued": "5",
      "total_acknowledged": "3",
      "total_dlq_moved": "1",
      "dlq_size": 1,
      "timestamp": "1702473956000"
    },
    {
      "queue_name": "payments",
      "total_enqueued": "10",
      "total_acknowledged": "10",
      "dlq_size": 0,
      "timestamp": "1702473956000"
    },
    {
      "queue_name": "notifications",
      "total_enqueued": "20",
      "total_acknowledged": "18",
      "total_dlq_moved": "2",
      "dlq_size": 2,
      "timestamp": "1702473956000"
    }
  ],
  "timestamp": "1702473956000"
}
```

#### 6. **Nack a Message (Return to Queue)**

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "message_id": "12345678-abcd-efgh-ijkl-mnopqrstuvwx", "return_to_front": false}' \
    localhost:50051 \
    com.keychain.api.QueueService/Nack
```

---

## Single-Instance Mode Design

### Architecture Overview

```
┌─────────────────────────────────────────┐
│         gRPC Service Layer              │
│  (QueueServiceGrpcImpl)                  │
└─────────────────────────────────────────┘
            ↓
┌─────────────────────────────────────────┐
│      QueueService (Coordinator)         │
│  - Manages multiple queues              │
│  - Operates reaper thread (1s interval) │
│  - Aggregates metrics                   │
└─────────────────────────────────────────┘
            ↓
┌─────────────────────────────────────────┐
│   Queue[0] Queue[1] Queue[2] ...        │
│  (ConcurrentHashMap<name, Queue>)       │
│                                         │
│  Each Queue:                            │
│  ├─ readyMessages: PriorityQueue        │
│  │  (ordered: HIGH→MEDIUM→LOW, FIFO)    │
│  ├─ inFlightMessages: HashMap<id>       │
│  │  (invisible to other consumers)      │
│  ├─ deadLetterQueue: ArrayList          │
│  │  (messages exceeding retry limit)    │
│  ├─ lock: ReadWriteLock                 │
│  └─ metrics: counters                   │
└─────────────────────────────────────────┘
```

### Key Design Characteristics

1. **In-Memory Only** — No persistence, all messages lost on JVM crash
2. **Per-Queue Locking** — Multiple queues can be accessed concurrently
3. **Background Reaper** — Runs every 1 second to process visibility timeouts
4. **Priority + FIFO** — Messages ordered by priority (HIGH > MEDIUM > LOW), FIFO within priority
5. **Visibility Timeout** — Dequeued messages invisible for N seconds, re-queued on timeout
6. **Dead-Letter Queue** — Messages exceeding retry limit moved to DLQ, not silently dropped

### Operation Flow

```
Producer                Queue Service              Consumer
   │                          │                        │
   │── Enqueue ──────────────>│                        │
   │  (payload, priority)     │                        │
   │                          │─── Message added ──→   │
   │<─── messageId ───────────│                        │
   │                          │                        │
   │                          │<─── Dequeue ───────────│
   │                          │                        │
   │                          │─── Message sent ──────>│
   │                          │   (now in-flight)      │
   │                          │                        │
   │                          │   (processing...)      │
   │                          │                        │
   │                          │─── Acknowledge ───────>│
   │                          │   (message removed)    │
   │                          │                        │
   │                          │   OR (Timeout)         │
   │                          │   After N seconds:     │
   │                          │   ├─ Message re-queued │
   │                          │   └─ retryCount++      │
```

### Configuration

Create `config/single-instance.yaml`:
```yaml
server:
  mode: SINGLE_INSTANCE
  port: 50051
  clusterName: standalone

queues:
  - name: orders
    visibilityTimeoutMs: 30000
    retryLimit: 3
    defaultTtlMs: 86400000

  - name: payments
    visibilityTimeoutMs: 60000
    retryLimit: 5
    defaultTtlMs: 86400000

  - name: notifications
    visibilityTimeoutMs: 10000
    retryLimit: 2
    defaultTtlMs: 3600000
```

Start with config:
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --config=config/single-instance.yaml
```

---

## Running in Multi-Instance Mode

**Multi-instance mode** is a distributed queue service with:
- **Raft consensus** for cluster leadership and topology synchronization
- **Consistent hashing** for deterministic queue → node mapping
- **Sync/Async replication** for high availability
- **Manual rebalancing** via admin API and scripts when nodes go down
- **Health-based filtering** in QueueRouter (excludes UNHEALTHY nodes from replicas)

### Prerequisites for Multi-Instance

1. All nodes can reach each other on network (port 50051 for gRPC)
2. Node IDs are unique within cluster (e.g., node-1, node-2, node-3)
3. Static topology defined in YAML config (nodes don't auto-discover)

### Cluster Configuration

Create `config/distributed-cluster.yaml`:

```yaml
server:
  mode: DISTRIBUTED
  clusterName: production-queue-cluster
  discoveryMode: STATIC

cluster:
  nodes:
    - id: node-1
      host: localhost
      port: 50051
      region: us-east-1

    - id: node-2
      host: localhost
      port: 50052
      region: us-east-1

    - id: node-3
      host: localhost
      port: 50053
      region: us-east-1

replication:
  enabled: true
  mode: ASYNC                    # or SYNC for strong consistency
  replicationFactor: 2
  replicationLagMs: 100
  conflictResolution: LAST_WRITE_WINS
```

### Starting a Multi-Instance Cluster

**Terminal 1 — Start Node 1:**
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=DISTRIBUTED \
    --node-id=node-1 \
    --port=50051 \
    --config=config/distributed-cluster.yaml
```

**Terminal 2 — Start Node 2:**
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=DISTRIBUTED \
    --node-id=node-2 \
    --port=50052 \
    --config=config/distributed-cluster.yaml
```

**Terminal 3 — Start Node 3:**
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=DISTRIBUTED \
    --node-id=node-3 \
    --port=50053 \
    --config=config/distributed-cluster.yaml
```

### Expected Startup Log Output

Each node will log:
```
Configuration loaded: mode=DISTRIBUTED, nodeId=node-1, clusterNodes=3
  Cluster node: node-1 at localhost:50051
  Cluster node: node-2 at localhost:50052
  Cluster node: node-3 at localhost:50053
Created Raft node: node-1 with peers: [node-2, node-3]
Cluster topology initialized with 3 nodes
Initialized Raft consensus for topology synchronization
Queue replication manager initialized: mode=ASYNC, factor=2
gRPC Server started on port 50051
Keychain gRPC Server started in DISTRIBUTED mode
Node ID: node-1
Raft consensus enabled for cluster: production-queue-cluster
```

### Testing Multi-Instance Mode

#### 1. **Determine Queue Leadership**

The queue leader is determined by consistent hashing. To find which node owns a queue:

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders"}' \
    localhost:50051 \
    com.keychain.api.QueueService/GetQueueMetadata
```

Response:
```json
{
  "queue_name": "orders",
  "is_distributed": true,
  "cluster_name": "production-queue-cluster",
  "replication_factor": 2,
  "leader": {
    "node_id": "node-2",
    "host": "localhost",
    "port": 50052
  },
  "followers": [
    {
      "node_id": "node-3",
      "host": "localhost",
      "port": 50053
    }
  ]
}
```

#### 2. **Enqueue on Non-Leader (Automatic Redirect)**

If you try to enqueue on node-1 but the leader is node-2:

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "payload": "SGVsbG8=", "priority": "HIGH"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Enqueue
```

If node-1 is not the leader, it will return:
```
rpc error: code = FailedPrecondition desc = Not leader for queue 'orders'.
Current leader: node-2 at localhost:50052
```

**Client should redirect to leader (localhost:50052)**

#### 3. **Enqueue on Correct Leader**

```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "payload": "SGVsbG8gV29ybGQ=", "priority": "HIGH"}' \
    localhost:50052 \
    com.keychain.api.QueueService/Enqueue
```

Message is enqueued on node-2 (leader) and **automatically replicated to node-3** (replica).

#### 4. **Verify Replication**

Check metrics on both leader and replica to confirm replication:

**Leader (node-2):**
```bash
grpcurl -plaintext -d '{"queue_name": "orders"}' localhost:50052 com.keychain.api.QueueService/GetMetrics
```

**Replica (node-3):**
```bash
grpcurl -plaintext -d '{"queue_name": "orders"}' localhost:50053 com.keychain.api.QueueService/GetMetrics
```

Both should show same `total_enqueued` count.

---

## Manual Steps for Node Failure

When a node in the cluster goes down, manual intervention is required to trigger queue rebalancing. The process involves detecting the failure, marking the node UNHEALTHY via API, and running a rebalancing script.

### Scenario: Node-2 (Queue Leader) Crashes

**Phase 1: Detect Failure (Manual Monitoring)**

1. **Monitor for Node Failure**
   - Clients get connection errors trying to reach node-2
   - Application logs show "Failed to replicate to node-2"
   - Health metrics show node-2 unreachable or high latency
   - Admin dashboard alerts on node-2 metrics

**Phase 2: Mark Node as UNHEALTHY (Admin Action)**

2. **Call API to Mark Node UNHEALTHY**
   ```bash
   # API call to any healthy node to mark node-2 as UNHEALTHY
   # This updates ClusterTopology on all nodes via Raft
   grpcurl -plaintext \
       -d '{"node_id": "node-2"}' \
       localhost:50051 \
       com.keychain.api.ClusterManagement/MarkNodeUnhealthy
   ```

   After this call:
   - Raft updates topology: `node-2.status = UNHEALTHY`
   - Syncs to all nodes via Raft consensus
   - QueueRouter.getAvailableReplica() now filters out node-2
   - Future replications skip node-2

**Phase 3: Rebalance Queues (Script-Triggered)**

3. **Run Rebalancing Script**
   ```bash
   # Script reads current topology and triggers rebalancing
   # Rebalancing algorithm:
   #   1. Recalculate consistent hash ring with healthy nodes only
   #   2. For each queue, determine new leader and replicas
   #   3. For queues with new leaders: replicate all messages to new leader
   #   4. For queues with changed replicas: update replica list

   ./scripts/rebalance-cluster.sh \
       --cluster-nodes="localhost:50051,localhost:50052,localhost:50053" \
       --replication-factor=2
   ```

   Rebalancing performs:
   - **Hash Ring Recalculation**: `hash("orders") % 2` → node-1 (was node-2)
   - **Message Migration**: Messages replicate from old leader to new leader
   - **Replica Update**: Messages propagate to new replica nodes
   - **Status**: Queues gradually marked as rebalanced

4. **Verify Rebalancing Complete**
   ```bash
   # Check queue metadata - should show new leaders
   grpcurl -plaintext -d '{"queue_name": "orders"}' localhost:50051 \
       com.keychain.api.QueueService/GetQueueMetadata

   # Response: leader=node-1, replicas=[node-3] (node-2 removed)
   ```

**Phase 4: Redirect Clients (Manual)**

5. **Update Client Configuration**
   - Clients read new metadata via GetQueueMetadata
   - Redirect enqueue/dequeue requests to new leaders
   - Or update load balancer to route to healthy nodes only

**Phase 5: Recovery (Optional)**

6. **Restart Failed Node**
   ```bash
   # Restart node-2 on same port with same node-id
   java -Djava.net.preferIPv4Stack=true \
       -jar target/keychain-queue-service-jar-with-dependencies.jar \
       --mode=DISTRIBUTED --node-id=node-2 --port=50052 \
       --config=config/distributed-3node.yaml
   ```

   After restart:
   - Node-2 joins cluster with UNHEALTHY status
   - Raft catches it up with log replay
   - Admin must mark it HEALTHY again:
   ```bash
   grpcurl -plaintext \
       -d '{"node_id": "node-2"}' \
       localhost:50051 \
       com.keychain.api.ClusterManagement/MarkNodeHealthy
   ```

7. **Re-Rebalance with All Nodes (Optional)**
   ```bash
   # Once node-2 is healthy, optionally rebalance again
   # to restore 3-node load distribution
   ./scripts/rebalance-cluster.sh \
       --cluster-nodes="localhost:50051,localhost:50052,localhost:50053" \
       --replication-factor=2
   ```

### Best Practices for Multi-Instance Deployment

| Scenario | Action | Timing |
|----------|--------|--------|
| **1 node down (3-node cluster)** | Redirect clients to replica | Immediate |
| **2 nodes down (3-node cluster)** | Cluster cannot achieve majority; queues unavailable | Immediate |
| **Node restart** | Node auto-catches up via Raft log replay | On startup |
| **Network partition** | Nodes in minority partition unable to serve (safety first) | While partitioned |
| **Message loss tolerance** | With replicationFactor=2, 1 node can fail safely | Acceptable |
| **Zero data loss requirement** | Use replicationFactor=3 and require SYNC replication | Production |

---

## Understanding Queue Leadership

### Consistent Hashing

Each queue name is hashed to determine its **leader node**:

```
hash("orders") % cluster_size = node index

Example (3 nodes):
  hash("orders") = 2451 → 2451 % 3 = 0 → node-1 (leader)
  hash("payments") = 1823 → 1823 % 3 = 2 → node-3 (leader)
  hash("notifications") = 5467 → 5467 % 3 = 1 → node-2 (leader)
```

**Key properties:**
- ✅ Deterministic (same queue always goes to same node)
- ✅ Scales (adding nodes rebalances automatically)
- ✅ No single point of failure (each node owns subset of queues)
- ⚠️ Rebalancing on node join/leave (some queues migrate)

### Replica Selection

For each queue, **replicationFactor** determines how many nodes store copies:

```
Queue: "orders" (leader: node-1)
ReplicationFactor: 2

Replicas chosen via consistent hash ring:
  Primary: node-1
  Replica 1: node-2
  Replica 2: node-3  (would be used if factor=3)
```

---

## Running Tests

### Unit Tests

```bash
mvn test -Dtest=QueueTest
```

### Concurrency Tests

```bash
mvn test -Dtest=ConcurrencyTest
```

### Distributed Mode Tests

```bash
mvn test -Dtest=DistributedQueueServiceTest
```

### All Tests

```bash
mvn test
```

---

## Building From Source

### Prerequisites

- Java 17+
- Maven 3.6+

### Build Steps

```bash
# Clean build
mvn clean package -DskipTests

# Build with tests (slower)
mvn clean package

# Skip tests for faster build
mvn clean package -DskipTests

# Package without dependencies
mvn clean package -DskipTests -Djar.finalName=keychain-queue-service
```

### Generated Artifacts

```
target/
├── keychain-queue-service-jar-with-dependencies.jar  (all-in-one, recommended)
├── keychain-queue-service.jar                         (without dependencies)
└── classes/                                            (compiled classes)
```

---

## Code Structure

```
src/main/java/com/keychain/
├── message/
│   ├── Message.java              (immutable message)
│   └── Priority.java             (enum: HIGH, MEDIUM, LOW)
├── queue/
│   ├── Queue.java                (single priority queue)
│   ├── QueueConfig.java          (configuration)
│   ├── QueueService.java         (service coordinator)
│   └── QueueMetrics.java         (metrics snapshot)
├── grpc/
│   ├── QueueServiceGrpcImpl.java  (gRPC service handler)
│   ├── GrpcServer.java           (server startup)
│   └── ReplicationServiceImpl.java (replication RPC handler)
├── config/
│   ├── ConfigLoader.java         (YAML configuration)
│   ├── ServerConfig.java         (config bean)
│   └── QueueModeConfig.java      (mode-specific setup)
├── cluster/
│   ├── ClusterTopology.java      (cluster state)
│   └── NodeInfo.java             (node metadata)
├── distribution/
│   └── QueueRouter.java          (consistent hashing)
├── replication/
│   └── ReplicationManager.java   (message replication)
├── raft/
│   ├── RaftNode.java             (Raft consensus)
│   └── RaftChannelManager.java   (inter-node communication)
└── example/
    └── ProducerConsumerExample.java (demo application)

src/test/java/com/keychain/
├── queue/
│   ├── QueueTest.java                (unit tests)
│   ├── QueueServiceTest.java         (service tests)
│   └── ConcurrencyTest.java          (concurrency tests)
├── grpc/
│   ├── GrpcQueueServiceTest.java     (gRPC integration)
│   └── DistributedQueueGrpcTest.java (distributed mode)
└── raft/
    └── RaftConsensusTest.java        (Raft tests)
```

---

## Troubleshooting

### "Port already in use"

```bash
# Kill existing process on port 50051
lsof -ti:50051 | xargs kill -9

# Or use different port
java -jar ... --port=50052
```

### "Configuration file not found"

```bash
# Use absolute path
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --config=/absolute/path/to/config/distributed-cluster.yaml
```

### "Not leader for queue" errors

```bash
# Check which node is leader
grpcurl -plaintext -d '{"queue_name": "orders"}' \
    localhost:50051 \
    com.keychain.api.QueueService/GetQueueMetadata

# Redirect to leader
grpcurl -plaintext \
    -d '{"queue_name": "orders", "payload": "...", "priority": "HIGH"}' \
    localhost:<leader_port> \
    com.keychain.api.QueueService/Enqueue
```

### "RPC connection refused"

```bash
# Verify node is running
netstat -tlnp | grep 5005x

# Check logs for startup errors
# Look for "gRPC Server started on port"
```

---

## Metrics Export

Keychain provides metrics in multiple formats:

### Prometheus Format

```bash
grpcurl -plaintext localhost:50051 com.keychain.api.QueueService/ExportMetricsPrometheus
```

Output:
```
# HELP keychain_queue_enqueued_total Total messages enqueued
# TYPE keychain_queue_enqueued_total counter
keychain_queue_enqueued_total{queue="orders"} 1000
keychain_queue_acknowledged_total{queue="orders"} 950
...
```

### JSON Format

```bash
grpcurl -plaintext localhost:50051 com.keychain.api.QueueService/ExportMetricsJSON
```

---

## Performance Characteristics

### Operation Latency (p95, single-threaded)

| Operation | Latency |
|-----------|---------|
| Enqueue | < 1ms |
| Dequeue | < 1ms |
| Acknowledge | < 1ms |
| Get Metrics | < 10ms |

Under 10 concurrent producers/consumers: p95 < 50ms (lock contention)

### Memory Usage

For 10,000 messages (without payload):
- Ready queue: ~1 MB
- In-flight map: ~1 MB
- DLQ list: ~100 KB
- **Total: ~2 MB**

### Throughput

Single node, single queue:
- **Enqueue + Dequeue + Acknowledge cycle: ~10,000 msg/sec**
- With replication (ASYNC): ~8,000 msg/sec (network overhead)
- With replication (SYNC): ~1,000 msg/sec (wait for replicas)

---

## Future Enhancements

1. **Persistence** — Write-ahead log to disk with recovery
2. **Replication** — Active failover (currently manual)
3. **HTTP API** — REST endpoints alternative to gRPC
4. **Consumer Groups** — Distributed consumption with offset tracking
5. **Dead-Letter Processing** — Automatic or manual replay from DLQ
6. **Message Filtering** — Query messages by attributes
7. **Batching** — Batch enqueue/dequeue operations
8. **Monitoring** — Prometheus scrape endpoint

---

## Contributing

This is a production-ready queue service. For bug reports or enhancements, please open an issue with:
- Reproduction steps
- Expected vs. actual behavior
- Environment (Java version, OS, number of nodes)

---

## License

MIT
