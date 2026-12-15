package com.keychain.cluster;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Represents a node in the distributed cluster.
 * Maintains node metadata, status, and connection information.
 */
public class NodeInfo {
    public enum NodeStatus {
        HEALTHY,
        UNHEALTHY,
        RECOVERING,
        LEFT
    }

    private final String nodeId;
    private final String host;
    private final int port;
    private final String region;
    private final Map<String, String> metadata;

    private volatile NodeStatus status;
    private volatile long lastHeartbeat;
    private volatile int consecutiveFailures;

    public NodeInfo(String nodeId, String host, int port, String region) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.region = region;
        this.metadata = new HashMap<>();
        this.status = NodeStatus.HEALTHY;
        this.lastHeartbeat = System.currentTimeMillis();
        this.consecutiveFailures = 0;
    }

    public NodeInfo(String nodeId, String host, int port) {
        this(nodeId, host, port, "unknown");
    }

    // Getters
    public String getNodeId() {
        return nodeId;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    public String getRegion() {
        return region;
    }

    public NodeStatus getStatus() {
        return status;
    }

    public long getLastHeartbeat() {
        return lastHeartbeat;
    }

    public int getConsecutiveFailures() {
        return consecutiveFailures;
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    // Status management
    public void markHealthy() {
        this.status = NodeStatus.HEALTHY;
        this.lastHeartbeat = System.currentTimeMillis();
        this.consecutiveFailures = 0;
    }

    public void markUnhealthy() {
        this.consecutiveFailures++;
        this.lastHeartbeat = System.currentTimeMillis();
        if (this.consecutiveFailures >= 3) {
            this.status = NodeStatus.UNHEALTHY;
        }
    }

    public void markRecovering() {
        this.status = NodeStatus.RECOVERING;
        this.lastHeartbeat = System.currentTimeMillis();
    }

    public void markLeft() {
        this.status = NodeStatus.LEFT;
    }

    public void resetFailures() {
        this.consecutiveFailures = 0;
    }

    // Utility methods
    public String getAddress() {
        return host + ":" + port;
    }

    public boolean isHealthy() {
        return status == NodeStatus.HEALTHY;
    }

    public boolean isAvailable() {
        return status == NodeStatus.HEALTHY || status == NodeStatus.RECOVERING;
    }

    public long getTimeSinceLastHeartbeat() {
        return System.currentTimeMillis() - lastHeartbeat;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        NodeInfo nodeInfo = (NodeInfo) o;
        return port == nodeInfo.port && Objects.equals(nodeId, nodeInfo.nodeId) && Objects.equals(host, nodeInfo.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(nodeId, host, port);
    }

    @Override
    public String toString() {
        return "NodeInfo{" +
                "nodeId='" + nodeId + '\'' +
                ", host='" + host + '\'' +
                ", port=" + port +
                ", region='" + region + '\'' +
                ", status=" + status +
                ", lastHeartbeat=" + lastHeartbeat +
                ", consecutiveFailures=" + consecutiveFailures +
                '}';
    }
}
