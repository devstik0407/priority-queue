package com.keychain.distribution;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import java.util.*;
import java.util.logging.Logger;

/**
 * Routes queue operations to appropriate nodes based on consistent hashing.
 * Handles single and multiple node routing for replication.
 */
public class QueueRouter {
    private static final Logger logger = Logger.getLogger(QueueRouter.class.getName());

    private final ClusterTopology topology;
    private final ConsistentHash<String> consistentHash;
    private final int replicationFactor;

    public QueueRouter(ClusterTopology topology, int replicationFactor) {
        this.topology = topology;
        this.replicationFactor = replicationFactor;
        this.consistentHash = new ConsistentHash<>();

        // Initialize the consistent hash ring with current nodes
        for (NodeInfo node : topology.getAllNodes()) {
            consistentHash.addNode(node.getNodeId());
        }
    }

    /**
     * Get the primary node for a queue, excluding unhealthy nodes.
     */
    public String getPrimaryNode(String queueName) {
        // Get all candidate nodes from the consistent hash ring
        List<String> candidates = consistentHash.getNodes(queueName, topology.getClusterSize());

        // Return the first healthy node
        for (String nodeId : candidates) {
            NodeInfo node = topology.getNode(nodeId);
            if (node != null && node.isHealthy()) {
                return nodeId;
            }
        }

        // If no healthy nodes, return the computed primary (may be unhealthy but it's the best we can do)
        return consistentHash.getNode(queueName);
    }

    /**
     * Get all replica nodes for a queue (including primary), preferring healthy nodes.
     */
    public List<String> getReplicaNodes(String queueName) {
        List<String> allNodes = consistentHash.getNodes(queueName, topology.getClusterSize());
        List<String> healthyReplicas = new ArrayList<>();

        // First pass: collect healthy nodes
        for (String nodeId : allNodes) {
            if (healthyReplicas.size() >= replicationFactor) {
                break;
            }
            NodeInfo node = topology.getNode(nodeId);
            if (node != null && node.isHealthy()) {
                healthyReplicas.add(nodeId);
            }
        }

        // If we don't have enough healthy replicas, add unhealthy ones as fallback
        if (healthyReplicas.size() < replicationFactor) {
            for (String nodeId : allNodes) {
                if (healthyReplicas.size() >= replicationFactor) {
                    break;
                }
                if (!healthyReplicas.contains(nodeId)) {
                    healthyReplicas.add(nodeId);
                }
            }
        }

        return healthyReplicas;
    }

    /**
     * Get only secondary replica nodes (excluding primary).
     */
    public List<String> getSecondaryNodes(String queueName) {
        List<String> all = getReplicaNodes(queueName);
        if (all.size() > 1) {
            return all.subList(1, all.size());
        }
        return Collections.emptyList();
    }

    /**
     * Check if this node is the primary for a queue.
     */
    public boolean isPrimaryNode(String queueName, String nodeId) {
        String primary = getPrimaryNode(queueName);
        return primary != null && primary.equals(nodeId);
    }

    /**
     * Check if this node is a replica for a queue.
     */
    public boolean isReplicaNode(String queueName, String nodeId) {
        List<String> replicas = getReplicaNodes(queueName);
        return replicas.contains(nodeId);
    }

    /**
     * Get the position of this node in the replica list.
     * 0 = primary, 1+ = secondary replicas.
     */
    public int getReplicaPosition(String queueName, String nodeId) {
        List<String> replicas = getReplicaNodes(queueName);
        return replicas.indexOf(nodeId);
    }

    /**
     * Add a node to the routing ring.
     */
    public void addNode(String nodeId) {
        consistentHash.addNode(nodeId);
        logger.info("Node " + nodeId + " added to routing ring");
    }

    /**
     * Remove a node from the routing ring.
     */
    public void removeNode(String nodeId) {
        consistentHash.removeNode(nodeId);
        logger.info("Node " + nodeId + " removed from routing ring");
    }

    /**
     * Get all healthy nodes available for routing.
     */
    public List<NodeInfo> getHealthyNodes() {
        return topology.getHealthyNodes();
    }

    /**
     * Get the first available healthy replica node for a queue.
     */
    public NodeInfo getAvailableReplica(String queueName) {
        List<String> replicas = getReplicaNodes(queueName);
        for (String replicaId : replicas) {
            NodeInfo node = topology.getNode(replicaId);
            if (node != null && node.isAvailable()) {
                return node;
            }
        }
        return null;
    }

    /**
     * Get all available healthy replicas for a queue.
     */
    public List<NodeInfo> getAvailableReplicas(String queueName) {
        List<NodeInfo> available = new ArrayList<>();
        List<String> replicas = getReplicaNodes(queueName);
        for (String replicaId : replicas) {
            NodeInfo node = topology.getNode(replicaId);
            if (node != null && node.isAvailable()) {
                available.add(node);
            }
        }
        return available;
    }

    /**
     * Check if a queue has quorum available (more than half replicas healthy).
     */
    public boolean hasQuorum(String queueName) {
        List<NodeInfo> available = getAvailableReplicas(queueName);
        return available.size() > replicationFactor / 2;
    }

    /**
     * Get routing statistics.
     */
    public Map<String, Object> getRoutingStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("consistentHashRing", consistentHash.toString());
        stats.put("replicationFactor", replicationFactor);
        stats.put("totalNodes", topology.getClusterSize());
        stats.put("healthyNodes", topology.getHealthyClusterSize());
        stats.put("loadDistribution", consistentHash.getLoadDistribution());
        return stats;
    }

    public int getReplicationFactor() {
        return replicationFactor;
    }

    public ClusterTopology getTopology() {
        return topology;
    }
}
