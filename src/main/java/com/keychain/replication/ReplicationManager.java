package com.keychain.replication;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import com.keychain.config.ReplicationMode;
import com.keychain.distribution.QueueRouter;
import com.keychain.grpc.api.QueueReplicationGrpc;
import com.keychain.grpc.api.ReplicateMessageRequest;
import com.keychain.grpc.api.ReplicateAckRequest;
import com.keychain.grpc.api.ReplicateNackRequest;
import com.keychain.grpc.api.ReplicationResponse;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Manages replication of queue operations across the cluster.
 * Handles both ASYNC and SYNC replication modes.
 */
public class ReplicationManager {
    private static final Logger logger = Logger.getLogger(ReplicationManager.class.getName());

    private final String localNodeId;
    private final ClusterTopology topology;
    private final QueueRouter router;
    private final ReplicationMode replicationMode;
    private final int replicationFactor;
    private final long replicationTimeoutMs;
    private final ExecutorService executor;
    private final Map<String, ManagedChannel> channels;  // Cache gRPC channels

    public ReplicationManager(String localNodeId, ClusterTopology topology, QueueRouter router,
                           ReplicationMode replicationMode, int replicationFactor) {
        this(localNodeId, topology, router, replicationMode, replicationFactor, 5000);
    }

    public ReplicationManager(String localNodeId, ClusterTopology topology, QueueRouter router,
                           ReplicationMode replicationMode, int replicationFactor,
                           long replicationTimeoutMs) {
        this.localNodeId = localNodeId;
        this.topology = topology;
        this.router = router;
        this.replicationMode = replicationMode;
        this.replicationFactor = replicationFactor;
        this.replicationTimeoutMs = replicationTimeoutMs;
        this.executor = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "ReplicationManager-" + localNodeId);
            t.setDaemon(true);
            return t;
        });
        this.channels = new ConcurrentHashMap<>();
    }

    /**
     * Get or create a gRPC channel to a node.
     */
    private ManagedChannel getChannel(String nodeId) {
        return channels.computeIfAbsent(nodeId, id -> {
            NodeInfo node = topology.getNode(id);
            if (node == null) {
                throw new IllegalArgumentException("Node " + id + " not found in topology");
            }

            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(node.getHost(), node.getPort())
                    .usePlaintext()
                    .keepAliveTime(30, TimeUnit.SECONDS)
                    .keepAliveTimeout(10, TimeUnit.SECONDS)
                    .keepAliveWithoutCalls(true)
                    .build();

            logger.info("Created replication channel to " + nodeId + " at " + node.getHost() + ":" + node.getPort());
            return channel;
        });
    }

    /**
     * Replicate a message to replica nodes.
     * For SYNC mode, waits for all replicas to ack. For ASYNC, returns immediately.
     */
    public void replicateMessage(String queueName, String messageId, byte[] payload,
                                int priority, long createdAt, long ttlMs) throws ReplicationException {
        List<String> replicas = router.getReplicaNodes(queueName);

        if (replicas.size() <= 1) {
            // No replication needed (only primary)
            return;
        }

        // Get secondary replicas (exclude primary)
        List<String> secondaryReplicas = replicas.subList(1, replicas.size());

        if (replicationMode == ReplicationMode.SYNC) {
            replicateSync(queueName, messageId, payload, priority, createdAt, ttlMs, secondaryReplicas);
        } else {
            // ASYNC replication
            replicateAsync(queueName, messageId, payload, priority, createdAt, ttlMs, secondaryReplicas);
        }
    }

    /**
     * Synchronous replication - waits for all replicas to acknowledge.
     */
    private void replicateSync(String queueName, String messageId, byte[] payload,
                              int priority, long createdAt, long ttlMs,
                              List<String> secondaryReplicas) throws ReplicationException {
        List<CompletableFuture<Boolean>> futures = new ArrayList<>();

        for (String replicaNodeId : secondaryReplicas) {
            CompletableFuture<Boolean> future = replicateToNode(queueName, messageId, payload,
                    priority, createdAt, ttlMs, replicaNodeId);
            futures.add(future);
        }

        // Wait for all replicas to complete
        CompletableFuture<Void> allFutures = CompletableFuture.allOf(
                futures.toArray(new CompletableFuture[0]));

        try {
            allFutures.get(replicationTimeoutMs, TimeUnit.MILLISECONDS);

            // Check if all succeeded
            for (CompletableFuture<Boolean> future : futures) {
                if (!future.get()) {
                    throw new ReplicationException("One or more replicas failed to replicate message " + messageId);
                }
            }
        } catch (TimeoutException e) {
            throw new ReplicationException("Replication timeout for message " + messageId, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplicationException("Replication interrupted for message " + messageId, e);
        } catch (ExecutionException e) {
            throw new ReplicationException("Replication failed for message " + messageId, e.getCause());
        }
    }

    /**
     * Asynchronous replication - returns immediately after primary operation.
     */
    private void replicateAsync(String queueName, String messageId, byte[] payload,
                               int priority, long createdAt, long ttlMs,
                               List<String> secondaryReplicas) {
        executor.submit(() -> {
            for (String replicaNodeId : secondaryReplicas) {
                try {
                    replicateToNode(queueName, messageId, payload, priority, createdAt, ttlMs, replicaNodeId)
                            .get(replicationTimeoutMs, TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    logger.log(Level.WARNING, "Async replication failed for message " + messageId +
                            " to node " + replicaNodeId, e);
                    // Continue with other replicas even if one fails
                }
            }
        });
    }

    /**
     * Replicate a message to a single node (async operation).
     */
    private CompletableFuture<Boolean> replicateToNode(String queueName, String messageId,
                                                       byte[] payload, int priority,
                                                       long createdAt, long ttlMs,
                                                       String replicaNodeId) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                NodeInfo replicaNode = topology.getNode(replicaNodeId);
                if (replicaNode == null) {
                    logger.warning("Replica node " + replicaNodeId + " not found in topology");
                    return false;
                }

                if (!replicaNode.isAvailable()) {
                    logger.warning("Replica node " + replicaNodeId + " is not available");
                    return false;
                }

                // Create gRPC channel and stub
                Channel channel = getChannel(replicaNodeId);
                QueueReplicationGrpc.QueueReplicationBlockingStub stub =
                    QueueReplicationGrpc.newBlockingStub(channel);

                // Build request
                ReplicateMessageRequest request = ReplicateMessageRequest.newBuilder()
                        .setQueueName(queueName)
                        .setMessageId(messageId)
                        .setPayload(com.google.protobuf.ByteString.copyFrom(payload))
                        .setPriority(priority)
                        .setCreatedAt(createdAt)
                        .setTtlMs(ttlMs)
                        .setSourceNodeId(localNodeId)
                        .build();

                // Send RPC with timeout
                ReplicationResponse response = stub
                        .withDeadlineAfter(replicationTimeoutMs, TimeUnit.MILLISECONDS)
                        .replicateMessage(request);

                boolean success = response.getSuccess();
                if (success) {
                    logger.fine("Successfully replicated message " + messageId + " to node " + replicaNodeId);
                } else {
                    logger.warning("Failed to replicate message " + messageId + " to node " + replicaNodeId +
                            ": " + response.getError());
                }
                return success;
            } catch (io.grpc.StatusRuntimeException e) {
                logger.log(Level.WARNING, "RPC error replicating message to node " + replicaNodeId +
                        ": " + e.getStatus(), e);
                return false;
            } catch (Exception e) {
                logger.log(Level.WARNING, "Error replicating message to node " + replicaNodeId, e);
                return false;
            }
        }, executor);
    }

    /**
     * Replicate an acknowledgement across the cluster.
     */
    public void replicateAck(String queueName, String messageId, String consumerId) throws ReplicationException {
        List<String> replicas = router.getReplicaNodes(queueName);
        List<String> secondaryReplicas = replicas.size() > 1 ? replicas.subList(1, replicas.size()) : Collections.emptyList();

        if (replicationMode == ReplicationMode.SYNC) {
            replicateAckSync(queueName, messageId, consumerId, secondaryReplicas);
        } else {
            replicateAckAsync(queueName, messageId, consumerId, secondaryReplicas);
        }
    }

    private void replicateAckSync(String queueName, String messageId, String consumerId,
                                  List<String> secondaryReplicas) throws ReplicationException {
        List<CompletableFuture<Boolean>> futures = new ArrayList<>();

        for (String replicaNodeId : secondaryReplicas) {
            CompletableFuture<Boolean> future = replicateAckToNode(queueName, messageId, consumerId, replicaNodeId);
            futures.add(future);
        }

        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .get(replicationTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new ReplicationException("Ack replication timeout for message " + messageId, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplicationException("Ack replication interrupted for message " + messageId, e);
        } catch (ExecutionException e) {
            throw new ReplicationException("Ack replication failed for message " + messageId, e.getCause());
        }
    }

    private void replicateAckAsync(String queueName, String messageId, String consumerId,
                                   List<String> secondaryReplicas) {
        executor.submit(() -> {
            for (String replicaNodeId : secondaryReplicas) {
                try {
                    replicateAckToNode(queueName, messageId, consumerId, replicaNodeId)
                            .get(replicationTimeoutMs, TimeUnit.MILLISECONDS);
                } catch (Exception e) {
                    logger.log(Level.WARNING, "Async ack replication failed for message " + messageId, e);
                }
            }
        });
    }

    private CompletableFuture<Boolean> replicateAckToNode(String queueName, String messageId,
                                                          String consumerId, String replicaNodeId) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                NodeInfo replicaNode = topology.getNode(replicaNodeId);
                if (replicaNode == null) {
                    logger.warning("Replica node " + replicaNodeId + " not found in topology");
                    return false;
                }

                if (!replicaNode.isAvailable()) {
                    logger.warning("Replica node " + replicaNodeId + " is not available");
                    return false;
                }

                // Create gRPC channel and stub
                Channel channel = getChannel(replicaNodeId);
                QueueReplicationGrpc.QueueReplicationBlockingStub stub =
                    QueueReplicationGrpc.newBlockingStub(channel);

                // Build request
                ReplicateAckRequest request = ReplicateAckRequest.newBuilder()
                        .setQueueName(queueName)
                        .setMessageId(messageId)
                        .setConsumerId(consumerId)
                        .setAckTimestamp(System.currentTimeMillis())
                        .setSourceNodeId(localNodeId)
                        .build();

                // Send RPC with timeout
                ReplicationResponse response = stub
                        .withDeadlineAfter(replicationTimeoutMs, TimeUnit.MILLISECONDS)
                        .replicateAck(request);

                boolean success = response.getSuccess();
                if (success) {
                    logger.fine("Successfully replicated ack for message " + messageId + " to node " + replicaNodeId);
                } else {
                    logger.warning("Failed to replicate ack for message " + messageId + " to node " + replicaNodeId +
                            ": " + response.getError());
                }
                return success;
            } catch (io.grpc.StatusRuntimeException e) {
                logger.log(Level.WARNING, "RPC error replicating ack to node " + replicaNodeId +
                        ": " + e.getStatus(), e);
                return false;
            } catch (Exception e) {
                logger.log(Level.WARNING, "Error replicating ack to node " + replicaNodeId, e);
                return false;
            }
        }, executor);
    }

    /**
     * Replicate a nack across the cluster.
     */
    public void replicateNack(String queueName, String messageId, String consumerId,
                             boolean returnToFront) throws ReplicationException {
        List<String> replicas = router.getReplicaNodes(queueName);
        List<String> secondaryReplicas = replicas.size() > 1 ? replicas.subList(1, replicas.size()) : Collections.emptyList();

        for (String replicaNodeId : secondaryReplicas) {
            if (replicationMode == ReplicationMode.SYNC) {
                try {
                    replicateNackToNode(queueName, messageId, consumerId, returnToFront, replicaNodeId)
                            .get(replicationTimeoutMs, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    throw new ReplicationException("Nack replication timeout for message " + messageId, e);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new ReplicationException("Nack replication interrupted for message " + messageId, e);
                } catch (ExecutionException e) {
                    throw new ReplicationException("Nack replication failed for message " + messageId, e.getCause());
                }
            } else {
                executor.submit(() -> {
                    try {
                        replicateNackToNode(queueName, messageId, consumerId, returnToFront, replicaNodeId)
                                .get(replicationTimeoutMs, TimeUnit.MILLISECONDS);
                    } catch (Exception e) {
                        logger.log(Level.WARNING, "Async nack replication failed for message " + messageId, e);
                    }
                });
            }
        }
    }

    private CompletableFuture<Boolean> replicateNackToNode(String queueName, String messageId,
                                                           String consumerId, boolean returnToFront,
                                                           String replicaNodeId) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                NodeInfo replicaNode = topology.getNode(replicaNodeId);
                if (replicaNode == null) {
                    logger.warning("Replica node " + replicaNodeId + " not found in topology");
                    return false;
                }

                if (!replicaNode.isAvailable()) {
                    logger.warning("Replica node " + replicaNodeId + " is not available");
                    return false;
                }

                // Create gRPC channel and stub
                Channel channel = getChannel(replicaNodeId);
                QueueReplicationGrpc.QueueReplicationBlockingStub stub =
                    QueueReplicationGrpc.newBlockingStub(channel);

                // Build request
                ReplicateNackRequest request = ReplicateNackRequest.newBuilder()
                        .setQueueName(queueName)
                        .setMessageId(messageId)
                        .setConsumerId(consumerId)
                        .setReturnToFront(returnToFront)
                        .setNackTimestamp(System.currentTimeMillis())
                        .setSourceNodeId(localNodeId)
                        .build();

                // Send RPC with timeout
                ReplicationResponse response = stub
                        .withDeadlineAfter(replicationTimeoutMs, TimeUnit.MILLISECONDS)
                        .replicateNack(request);

                boolean success = response.getSuccess();
                if (success) {
                    logger.fine("Successfully replicated nack for message " + messageId + " to node " + replicaNodeId);
                } else {
                    logger.warning("Failed to replicate nack for message " + messageId + " to node " + replicaNodeId +
                            ": " + response.getError());
                }
                return success;
            } catch (io.grpc.StatusRuntimeException e) {
                logger.log(Level.WARNING, "RPC error replicating nack to node " + replicaNodeId +
                        ": " + e.getStatus(), e);
                return false;
            } catch (Exception e) {
                logger.log(Level.WARNING, "Error replicating nack to node " + replicaNodeId, e);
                return false;
            }
        }, executor);
    }

    /**
     * Shutdown the replication manager.
     */
    public void shutdown() {
        // Close all gRPC channels
        for (ManagedChannel channel : channels.values()) {
            try {
                channel.shutdown();
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        channels.clear();

        // Shutdown executor
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("ReplicationManager stopped");
    }

    public ReplicationMode getReplicationMode() {
        return replicationMode;
    }

    public int getReplicationFactor() {
        return replicationFactor;
    }
}
