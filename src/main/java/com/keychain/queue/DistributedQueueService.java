package com.keychain.queue;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import com.keychain.distribution.QueueRouter;
import com.keychain.raft.RaftNode;
import com.keychain.replication.ReplicationManager;
import com.keychain.replication.ReplicationException;
import java.util.List;
import java.util.logging.Logger;
import java.util.logging.Level;

/**
 * Distributed queue service that checks leadership before serving requests.
 *
 * In distributed mode:
 * - Queue operations are sharded across multiple nodes
 * - Each queue/shard has a leader node that owns it
 * - Operations (enqueue, dequeue, ack, nack) are only allowed on leader
 * - Followers redirect clients to the leader via NotLeaderException
 */
public class DistributedQueueService extends QueueService {
    private static final Logger logger = Logger.getLogger(DistributedQueueService.class.getName());

    private final String localNodeId;
    private final RaftNode raftNode;
    private final QueueRouter router;
    private final ClusterTopology topology;
    private final ReplicationManager replicationManager;

    public DistributedQueueService(String localNodeId, RaftNode raftNode,
                                  QueueRouter router, ClusterTopology topology,
                                  ReplicationManager replicationManager) {
        super();
        this.localNodeId = localNodeId;
        this.raftNode = raftNode;
        this.router = router;
        this.topology = topology;
        this.replicationManager = replicationManager;

        logger.info("DistributedQueueService initialized for node: " + localNodeId);
    }

    /**
     * Check if this node is the leader for the given queue.
     * Throws NotLeaderException if not.
     */
    private void checkLeadership(String queueName) {
        // Get the primary (leader) node for this queue
        String leaderNodeId = router.getPrimaryNode(queueName);

        if (!localNodeId.equals(leaderNodeId)) {
            // This node is not the leader
            NodeInfo leaderInfo = topology.getNode(leaderNodeId);
            if (leaderInfo != null) {
                throw new NotLeaderException(
                    queueName,
                    localNodeId,
                    leaderNodeId,
                    leaderInfo.getHost(),
                    leaderInfo.getPort()
                );
            } else {
                throw new NotLeaderException(queueName, localNodeId);
            }
        }
    }

    /**
     * Override enqueue to check leadership and replicate to replicas.
     */
    @Override
    public String enqueue(String queueName, byte[] payload,
                         com.keychain.message.Priority priority, Long ttlMs) {
        checkLeadership(queueName);
        logger.fine("Node " + localNodeId + " is leader for queue " + queueName +
                   ", processing enqueue");

        // Enqueue locally
        String messageId = super.enqueue(queueName, payload, priority, ttlMs);

        // Replicate to other nodes if replication is enabled
        if (replicationManager != null) {
            try {
                long createdAt = System.currentTimeMillis();
                long ttl = ttlMs != null ? ttlMs : 86400000;  // Default 1 day
                int priorityValue = priority != null ? priority.getLevel() : 1;  // Default MEDIUM

                replicationManager.replicateMessage(queueName, messageId, payload, priorityValue, createdAt, ttl);
                logger.fine("Replicated message " + messageId + " to replicas");
            } catch (ReplicationException e) {
                logger.log(Level.WARNING, "Failed to replicate message " + messageId, e);
                // Don't fail the enqueue operation if replication fails - client already has the message
            }
        }

        return messageId;
    }

    /**
     * Override dequeue to check leadership.
     */
    @Override
    public com.keychain.message.Message dequeue(String queueName) {
        checkLeadership(queueName);
        logger.fine("Node " + localNodeId + " is leader for queue " + queueName +
                   ", processing dequeue");
        return super.dequeue(queueName);
    }

    /**
     * Override acknowledge to check leadership and replicate ack.
     */
    @Override
    public boolean acknowledge(String queueName, String messageId) {
        checkLeadership(queueName);
        logger.fine("Node " + localNodeId + " is leader for queue " + queueName +
                   ", processing acknowledge");

        // Acknowledge locally
        boolean result = super.acknowledge(queueName, messageId);

        // Replicate ack to other nodes if replication is enabled
        if (result && replicationManager != null) {
            try {
                String consumerId = "system";  // Could be tracked from dequeue operation
                replicationManager.replicateAck(queueName, messageId, consumerId);
                logger.fine("Replicated ack for message " + messageId + " to replicas");
            } catch (ReplicationException e) {
                logger.log(Level.WARNING, "Failed to replicate ack for message " + messageId, e);
                // Don't fail the ack operation if replication fails - message is already acknowledged locally
            }
        }

        return result;
    }

    /**
     * Get metadata about a queue including leader and follower information.
     */
    public QueueMetadataInfo getQueueMetadata(String queueName) {
        // Verify topology has nodes
        int topologySize = topology.getClusterSize();
        if (topologySize == 0) {
            logger.warning("Cluster topology is empty! Nodes: " + topology.getAllNodes());
            throw new IllegalArgumentException("Cluster topology has no nodes. Topology size: " + topologySize);
        }

        // Get primary (leader) node
        String leaderNodeId = router.getPrimaryNode(queueName);
        if (leaderNodeId == null) {
            logger.warning("No leader found for queue: " + queueName + ". Topology size: " + topologySize +
                         ", Nodes: " + topology.getAllNodes());
            throw new IllegalArgumentException("No nodes available in cluster topology");
        }
        NodeInfo leaderInfo = topology.getNode(leaderNodeId);

        // Check if the computed leader is healthy; if not, use an available replica
        if (leaderInfo != null && !leaderInfo.isAvailable()) {
            logger.warning("Computed leader " + leaderNodeId + " for queue " + queueName +
                         " is not available (status: " + leaderInfo.getStatus() + "). Attempting to use a healthy replica.");
            NodeInfo availableReplica = router.getAvailableReplica(queueName);
            if (availableReplica != null) {
                logger.info("Using available replica " + availableReplica.getNodeId() + " as leader for queue " + queueName);
                leaderInfo = availableReplica;
                leaderNodeId = availableReplica.getNodeId();
            }
        }

        // Get replica (follower) nodes
        List<String> replicaNodeIds = router.getReplicaNodes(queueName);
        java.util.List<NodeInfo> followerInfos = new java.util.ArrayList<>();

        // Skip the first replica (which is the leader) and get followers
        for (int i = 1; i < replicaNodeIds.size(); i++) {
            String replicaNodeId = replicaNodeIds.get(i);
            NodeInfo replicaInfo = topology.getNode(replicaNodeId);
            if (replicaInfo != null && !replicaNodeId.equals(leaderNodeId)) {  // Don't duplicate leader
                followerInfos.add(replicaInfo);
            }
        }

        return new QueueMetadataInfo(
            queueName,
            leaderInfo,
            followerInfos,
            true,  // isDistributed
            topology.getClusterName(),
            router.getReplicationFactor()
        );
    }

    /**
     * Information about a queue in distributed mode.
     */
    public static class QueueMetadataInfo {
        public final String queueName;
        public final NodeInfo leader;
        public final List<NodeInfo> followers;
        public final boolean isDistributed;
        public final String clusterName;
        public final int replicationFactor;

        public QueueMetadataInfo(String queueName, NodeInfo leader,
                               List<NodeInfo> followers, boolean isDistributed,
                               String clusterName, int replicationFactor) {
            this.queueName = queueName;
            this.leader = leader;
            this.followers = followers;
            this.isDistributed = isDistributed;
            this.clusterName = clusterName;
            this.replicationFactor = replicationFactor;
        }
    }
}
