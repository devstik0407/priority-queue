# Keychain Quick Reference Card

## Installation & Build

```bash
mvn clean package -DskipTests
```

---

## Starting Services

### Single-Instance Mode
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=SINGLE_INSTANCE \
    --port=50051
```

### Multi-Instance Mode (3 Nodes)

**Terminal 1:**
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=DISTRIBUTED --node-id=node-1 --port=50051 \
    --config=config/distributed-cluster.yaml
```

**Terminal 2:**
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=DISTRIBUTED --node-id=node-2 --port=50052 \
    --config=config/distributed-cluster.yaml
```

**Terminal 3:**
```bash
java -jar target/keychain-queue-service-jar-with-dependencies.jar \
    --mode=DISTRIBUTED --node-id=node-3 --port=50053 \
    --config=config/distributed-cluster.yaml
```

---

## gRPC API Commands

### 1. Enqueue Message
```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "payload": "SGVsbG8gV29ybGQ=", "priority": "HIGH"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Enqueue
```

**Response:**
```json
{
  "messageId": "uuid-string",
  "timestamp": "1234567890"
}
```

---

### 2. Dequeue Message
```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "consumer_id": "consumer-1"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Dequeue
```

**Response:**
```json
{
  "id": "message-id",
  "payload": "SGVsbG8gV29ybGQ=",
  "priority": "HIGH",
  "created_at": "1234567890",
  "retry_count": 0
}
```

---

### 3. Acknowledge Message
```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "message_id": "message-id"}' \
    localhost:50051 \
    com.keychain.api.QueueService/Acknowledge
```

**Response:**
```json
{
  "success": true
}
```

---

### 4. Get Queue Metrics
```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders"}' \
    localhost:50051 \
    com.keychain.api.QueueService/GetMetrics
```

**Response:**
```json
{
  "queue_name": "orders",
  "total_enqueued": "5",
  "total_acknowledged": "3",
  "total_dlq_moved": "1",
  "oldest_message_age_seconds": "45",
  "in_flight_count": "1",
  "dlq_size": 1,
  "timestamp": "1234567890"
}
```

---

### 5. Get All Queues Metrics
```bash
grpcurl -plaintext \
    localhost:50051 \
    com.keychain.api.QueueService/GetAllMetrics
```

---

### 6. Get Queue Metadata (Multi-Instance Only)
```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders"}' \
    localhost:50051 \
    com.keychain.api.QueueService/GetQueueMetadata
```

**Response:**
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

---

### 7. Nack Message (Return to Queue)
```bash
grpcurl -plaintext \
    -d '{"queue_name": "orders", "message_id": "message-id", "return_to_front": false}' \
    localhost:50051 \
    com.keychain.api.QueueService/Nack
```

---

## Running Tests

| Command | Purpose |
|---------|---------|
| `mvn test -Dtest=QueueTest` | Unit tests for single queue |
| `mvn test -Dtest=ConcurrencyTest` | Concurrency stress tests |
| `mvn test -Dtest=DistributedQueueServiceTest` | Distributed mode tests |
| `mvn test` | All tests |

---

## Configuration Files

### Single-Instance (config/single-instance.yaml)
```yaml
server:
  mode: SINGLE_INSTANCE
  port: 50051

queues:
  - name: orders
    visibilityTimeoutMs: 30000
    retryLimit: 3
    defaultTtlMs: 86400000
```

### Multi-Instance (config/distributed-cluster.yaml)
```yaml
server:
  mode: DISTRIBUTED
  clusterName: production-queue-cluster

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
  mode: ASYNC          # or SYNC
  replicationFactor: 2
```

---

## Key Design Points

| Aspect | Single-Instance | Multi-Instance |
|--------|-----------------|-----------------|
| **Persistence** | ❌ In-memory only | ⚠️ Replicated only |
| **Latency** | < 1ms | 1-2ms (ASYNC), 50-200ms (SYNC) |
| **Throughput** | ~100K msg/sec | 8K (ASYNC), 1K (SYNC) |
| **Availability** | Single point of failure | Tolerates 1 node failure (3-node) |
| **Data Loss** | Total on crash | 0 with SYNC + replication |
| **Use Case** | Development | Production |

---

## Troubleshooting

| Issue | Solution |
|-------|----------|
| **Port already in use** | `lsof -ti:50051 \| xargs kill -9` |
| **Configuration not found** | Use absolute path with `--config` |
| **Not leader error** | Use `GetQueueMetadata` to find leader, redirect there |
| **Connection refused** | Verify node is running: `netstat -tlnp \| grep 5005x` |

---

## Common Workflows

### Workflow 1: Producer-Consumer Loop (Single-Instance)

```bash
# Terminal 1: Send 3 messages
grpcurl -plaintext -d '{"queue_name": "orders", "payload": "...", "priority": "HIGH"}' \
    localhost:50051 com.keychain.api.QueueService/Enqueue

# Terminal 2: Consume and acknowledge
MSG=$(grpcurl -plaintext -d '{"queue_name": "orders", "consumer_id": "c1"}' \
    localhost:50051 com.keychain.api.QueueService/Dequeue)

MSG_ID=$(echo $MSG | jq -r '.id')

grpcurl -plaintext -d '{"queue_name": "orders", "message_id": "'$MSG_ID'"}' \
    localhost:50051 com.keychain.api.QueueService/Acknowledge

# Terminal 1: Check metrics
grpcurl -plaintext -d '{"queue_name": "orders"}' \
    localhost:50051 com.keychain.api.QueueService/GetMetrics
```

### Workflow 2: Multi-Node Failover

```bash
# 1. Find leader
grpcurl -plaintext -d '{"queue_name": "orders"}' localhost:50051 \
    com.keychain.api.QueueService/GetQueueMetadata

# 2. If leader is node-2, enqueue there
grpcurl -plaintext -d '{"queue_name": "orders", "payload": "...", "priority": "HIGH"}' \
    localhost:50052 com.keychain.api.QueueService/Enqueue

# 3. If node-2 crashes, use replica (e.g., node-3)
grpcurl -plaintext -d '{"queue_name": "orders", "consumer_id": "c1"}' \
    localhost:50053 com.keychain.api.QueueService/Dequeue
```

---

## Performance Tips

| Goal | Action |
|------|--------|
| **Maximize throughput** | Use ASYNC replication, increase batch size |
| **Minimize latency** | Use single-instance mode |
| **Ensure durability** | Use SYNC replication, replicationFactor=3 |
| **Handle failures** | Use replicationFactor=2+, monitor logs |

---

## Important Logs to Monitor

```bash
# Raft leader election
"Became leader for term X"
"Starting election for term X"

# Replication
"Successfully replicated message X to replicas"
"Failed to replicate to node-2"

# Topology changes
"Set node status: node-2 -> UNHEALTHY"
"Cluster topology initialized with 3 nodes"

# Server startup
"gRPC Server started on port 50051"
"Queue replication manager initialized: mode=ASYNC"
```

---

## See Also

- **README.md** — Installation, quick start, testing guide
- **ARCHITECTURE.md** — Detailed design, Raft, replication, failure handling

---
