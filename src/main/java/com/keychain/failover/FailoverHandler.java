package com.keychain.failover;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import com.keychain.distribution.QueueRouter;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Handles automatic failover when primary nodes become unavailable.
 * Promotes replica nodes to primary and triggers recovery when needed.
 */
public class FailoverHandler {
    private static final Logger logger = Logger.getLogger(FailoverHandler.class.getName());

    private final String localNodeId;
    private final ClusterTopology topology;
    private final QueueRouter router;
    private final ExecutorService executor;
    private final long failoverTimeoutMs;
    private final Map<String, Long> failoverTimestamps;

    public FailoverHandler(String localNodeId, ClusterTopology topology, QueueRouter router) {
        this(localNodeId, topology, router, 30000);
    }

    public FailoverHandler(String localNodeId, ClusterTopology topology, QueueRouter router,
                          long failoverTimeoutMs) {
        this.localNodeId = localNodeId;
        this.topology = topology;
        this.router = router;
        this.failoverTimeoutMs = failoverTimeoutMs;
        this.executor = Executors.newFixedThreadPool(2, r -> {
            Thread t = new Thread(r, "FailoverHandler-" + localNodeId);
            t.setDaemon(true);
            return t;
        });
        this.failoverTimestamps = new ConcurrentHashMap<>();
    }

    /**
     * Trigger failover when a primary node becomes unavailable.
     * This should be called when health checker detects a node failure.
     */
    public void handleNodeFailure(String failedNodeId) {
        // Check if we've already initiated failover for this node recently
        Long lastFailoverTime = failoverTimestamps.get(failedNodeId);
        long now = System.currentTimeMillis();

        if (lastFailoverTime != null && (now - lastFailoverTime) < failoverTimeoutMs) {
            logger.warning("Failover already in progress for node " + failedNodeId);
            return;
        }

        failoverTimestamps.put(failedNodeId, now);

        logger.warning("Node failure detected: " + failedNodeId + ". Starting failover procedure.");
        executor.submit(() -> performFailover(failedNodeId));
    }

    /**
     * Perform failover for a failed node.
     */
    private void performFailover(String failedNodeId) {
        try {
            // Step 1: Identify all queues for which this node is primary
            List<String> affectedQueues = findQueuesWithPrimaryNode(failedNodeId);

            if (affectedQueues.isEmpty()) {
                logger.info("Node " + failedNodeId + " is not primary for any queue");
                return;
            }

            logger.info("Failover: " + affectedQueues.size() + " queues affected");

            // Step 2: For each affected queue, promote the first available replica
            for (String queueName : affectedQueues) {
                promoteReplicaToPrimary(queueName, failedNodeId);
            }

            logger.info("Failover completed for node " + failedNodeId);
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error during failover for node " + failedNodeId, e);
        }
    }

    /**
     * Find all queues where the given node is the primary.
     * This is determined by consistent hashing.
     */
    private List<String> findQueuesWithPrimaryNode(String nodeId) {
        List<String> affectedQueues = new ArrayList<>();

        // Note: In production, you would iterate through all queue names.
        // For now, we return an empty list as a placeholder.
        // In a real implementation, you would:
        // 1. Maintain a registry of queue names
        // 2. For each queue, check if router.isPrimaryNode(queueName, nodeId)
        // 3. Add to affectedQueues if true

        return affectedQueues;
    }

    /**
     * Promote a replica node to primary for a queue.
     */
    private void promoteReplicaToPrimary(String queueName, String failedNodeId) {
        try {
            // Get available replicas for this queue
            List<NodeInfo> availableReplicas = router.getAvailableReplicas(queueName);

            if (availableReplicas.isEmpty()) {
                logger.severe("No available replicas for queue " + queueName +
                        ". Queue may be temporarily unavailable.");
                return;
            }

            // The first available replica becomes the new primary
            NodeInfo newPrimary = availableReplicas.get(0);

            logger.info("Promoting replica " + newPrimary.getNodeId() + " to primary for queue " + queueName);

            // Step 1: Mark the new primary as recovering (before it becomes primary)
            topology.markNodeRecovering(newPrimary.getNodeId());

            // Step 2: In production, send a message to the new primary node telling it to assume
            // responsibility for this queue
            // TODO: notifyNodeTakePrimary(queueName, newPrimary);

            // Step 3: Update routing table if this is the local node
            if (newPrimary.getNodeId().equals(localNodeId)) {
                logger.info("Local node " + localNodeId + " is now primary for queue " + queueName);
            }

            // Step 4: Trigger recovery for other replicas
            triggerRecovery(queueName, newPrimary.getNodeId());

            logger.info("Queue " + queueName + " failover completed. New primary: " + newPrimary.getNodeId());
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error promoting replica for queue " + queueName, e);
        }
    }

    /**
     * Trigger recovery to resync replicas with the new primary.
     */
    private void triggerRecovery(String queueName, String newPrimaryNodeId) {
        executor.submit(() -> {
            try {
                List<NodeInfo> secondaryReplicas = router.getAvailableReplicas(queueName).stream()
                        .filter(node -> !node.getNodeId().equals(newPrimaryNodeId))
                        .toList();

                for (NodeInfo replica : secondaryReplicas) {
                    if (replica.getNodeId().equals(localNodeId)) {
                        // Trigger local recovery
                        logger.info("Initiating local recovery for queue " + queueName);
                        // TODO: triggerLocalStateSync(queueName, newPrimaryNodeId);
                    } else {
                        // Send recovery request to remote node
                        logger.info("Requesting recovery on node " + replica.getNodeId() + " for queue " + queueName);
                        // TODO: sendRecoveryRequest(replica, queueName, newPrimaryNodeId);
                    }
                }
            } catch (Exception e) {
                logger.log(Level.WARNING, "Error triggering recovery for queue " + queueName, e);
            }
        });
    }

    /**
     * Handle node recovery when a previously failed node comes back online.
     */
    public void handleNodeRecovery(String recoveredNodeId) {
        logger.info("Node recovery detected: " + recoveredNodeId);

        executor.submit(() -> {
            try {
                // Mark the node as healthy
                topology.markNodeHealthy(recoveredNodeId);

                // Clear the failover timestamp
                failoverTimestamps.remove(recoveredNodeId);

                // In production, you might want to:
                // 1. Rebalance queues back to their original primary nodes
                // 2. Trigger state sync to bring the recovered node up to date
                // 3. Gradually move load back to the recovered node

                logger.info("Node " + recoveredNodeId + " recovery completed");
            } catch (Exception e) {
                logger.log(Level.WARNING, "Error handling node recovery for " + recoveredNodeId, e);
            }
        });
    }

    /**
     * Check if a node needs failover (failed for too long).
     */
    public boolean requiresFailover(String nodeId) {
        NodeInfo node = topology.getNode(nodeId);
        if (node == null) {
            return false;
        }

        return !node.isAvailable() && node.getTimeSinceLastHeartbeat() > failoverTimeoutMs;
    }

    /**
     * Get failover statistics.
     */
    public Map<String, Object> getFailoverStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("failoverTimeout", failoverTimeoutMs);
        stats.put("activeFailovers", failoverTimestamps.size());
        stats.put("unhealthyNodes", topology.getUnhealthyNodes().size());
        stats.put("totalNodes", topology.getClusterSize());
        return stats;
    }

    /**
     * Shutdown the failover handler.
     */
    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        logger.info("FailoverHandler stopped");
    }

    public long getFailoverTimeoutMs() {
        return failoverTimeoutMs;
    }
}
