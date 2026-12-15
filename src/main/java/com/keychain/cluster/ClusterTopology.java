package com.keychain.cluster;

import com.keychain.config.ServerConfig;
import com.keychain.config.NodeConfig;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Maintains the current state of the distributed cluster.
 * Tracks node health, status, and provides node discovery.
 */
public class ClusterTopology {
    private final String clusterName;
    private final String localNodeId;
    private final Map<String, NodeInfo> nodeRegistry;
    private volatile boolean isInitialized;

    public ClusterTopology(String clusterName, String localNodeId) {
        this.clusterName = clusterName;
        this.localNodeId = localNodeId;
        this.nodeRegistry = new ConcurrentHashMap<>();
        this.isInitialized = false;
    }

    /**
     * Initialize topology from server configuration.
     */
    public static ClusterTopology fromServerConfig(ServerConfig config) {
        ClusterTopology topology = new ClusterTopology(config.getClusterName(), config.getNodeId());

        for (NodeConfig nodeConfig : config.getClusterNodes()) {
            topology.addNode(new NodeInfo(
                    nodeConfig.getId(),
                    nodeConfig.getHost(),
                    nodeConfig.getPort(),
                    nodeConfig.getRegion()
            ));
        }

        topology.isInitialized = true;
        return topology;
    }

    /**
     * Add a node to the topology.
     */
    public void addNode(NodeInfo nodeInfo) {
        nodeRegistry.put(nodeInfo.getNodeId(), nodeInfo);
    }

    /**
     * Remove a node from the topology.
     */
    public void removeNode(String nodeId) {
        NodeInfo node = nodeRegistry.get(nodeId);
        if (node != null) {
            node.markLeft();
        }
    }

    /**
     * Get a node by its ID.
     */
    public NodeInfo getNode(String nodeId) {
        return nodeRegistry.get(nodeId);
    }

    /**
     * Get the local node.
     */
    public NodeInfo getLocalNode() {
        return nodeRegistry.get(localNodeId);
    }

    /**
     * Get all nodes in the cluster.
     */
    public List<NodeInfo> getAllNodes() {
        return new ArrayList<>(nodeRegistry.values());
    }

    /**
     * Get all healthy nodes.
     */
    public List<NodeInfo> getHealthyNodes() {
        return nodeRegistry.values().stream()
                .filter(NodeInfo::isHealthy)
                .collect(Collectors.toList());
    }

    /**
     * Get all available nodes (healthy or recovering).
     */
    public List<NodeInfo> getAvailableNodes() {
        return nodeRegistry.values().stream()
                .filter(NodeInfo::isAvailable)
                .collect(Collectors.toList());
    }

    /**
     * Get all unhealthy nodes.
     */
    public List<NodeInfo> getUnhealthyNodes() {
        return nodeRegistry.values().stream()
                .filter(node -> !node.isAvailable())
                .collect(Collectors.toList());
    }

    /**
     * Mark a node as healthy.
     */
    public void markNodeHealthy(String nodeId) {
        NodeInfo node = nodeRegistry.get(nodeId);
        if (node != null) {
            node.markHealthy();
        }
    }

    /**
     * Mark a node as unhealthy.
     */
    public void markNodeUnhealthy(String nodeId) {
        NodeInfo node = nodeRegistry.get(nodeId);
        if (node != null) {
            node.markUnhealthy();
        }
    }

    /**
     * Mark a node as recovering.
     */
    public void markNodeRecovering(String nodeId) {
        NodeInfo node = nodeRegistry.get(nodeId);
        if (node != null) {
            node.markRecovering();
        }
    }

    /**
     * Reset failure counter for a node.
     */
    public void resetNodeFailures(String nodeId) {
        NodeInfo node = nodeRegistry.get(nodeId);
        if (node != null) {
            node.resetFailures();
        }
    }

    /**
     * Get cluster size.
     */
    public int getClusterSize() {
        return nodeRegistry.size();
    }

    /**
     * Get healthy cluster size.
     */
    public int getHealthyClusterSize() {
        return (int) nodeRegistry.values().stream()
                .filter(NodeInfo::isHealthy)
                .count();
    }

    /**
     * Check if a quorum is available (more than half nodes healthy).
     */
    public boolean isQuorumAvailable() {
        int healthyCount = getHealthyClusterSize();
        int totalCount = getClusterSize();
        return healthyCount > totalCount / 2;
    }

    /**
     * Get cluster name.
     */
    public String getClusterName() {
        return clusterName;
    }

    /**
     * Get local node ID.
     */
    public String getLocalNodeId() {
        return localNodeId;
    }

    /**
     * Check if topology is initialized.
     */
    public boolean isInitialized() {
        return isInitialized;
    }

    @Override
    public String toString() {
        return "ClusterTopology{" +
                "clusterName='" + clusterName + '\'' +
                ", localNodeId='" + localNodeId + '\'' +
                ", totalNodes=" + getClusterSize() +
                ", healthyNodes=" + getHealthyClusterSize() +
                '}';
    }
}
