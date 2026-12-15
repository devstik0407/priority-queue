package com.keychain.config;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Server configuration that supports both single-instance and distributed modes.
 * Can be loaded from YAML file or environment variables.
 */
public class ServerConfig {
    private QueueMode mode;
    private int port;
    private String nodeId;              // For distributed mode
    private String clusterName;         // For distributed mode
    private DiscoveryMode discoveryMode;// For distributed mode
    private List<NodeConfig> clusterNodes;
    private ReplicationConfig replication;

    // Constructors
    public ServerConfig() {
        this.mode = QueueMode.SINGLE_INSTANCE;
        this.port = 50051;
        this.clusterNodes = new ArrayList<>();
        this.replication = new ReplicationConfig();
        this.discoveryMode = DiscoveryMode.STATIC;
    }

    public ServerConfig(QueueMode mode, int port) {
        this.mode = mode;
        this.port = port;
        this.clusterNodes = new ArrayList<>();
        this.replication = new ReplicationConfig();
        this.discoveryMode = DiscoveryMode.STATIC;
    }

    // Getters
    public QueueMode getMode() {
        return mode;
    }

    public int getPort() {
        return port;
    }

    public String getNodeId() {
        return nodeId;
    }

    public String getClusterName() {
        return clusterName;
    }

    public DiscoveryMode getDiscoveryMode() {
        return discoveryMode;
    }

    public List<NodeConfig> getClusterNodes() {
        return clusterNodes;
    }

    public ReplicationConfig getReplication() {
        return replication;
    }

    // Setters
    public void setMode(QueueMode mode) {
        this.mode = mode;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public void setClusterName(String clusterName) {
        this.clusterName = clusterName;
    }

    public void setDiscoveryMode(DiscoveryMode discoveryMode) {
        this.discoveryMode = discoveryMode;
    }

    public void setClusterNodes(List<NodeConfig> clusterNodes) {
        this.clusterNodes = clusterNodes;
    }

    public void setReplication(ReplicationConfig replication) {
        this.replication = replication;
    }

    // Builder pattern for easier construction
    public static Builder builder(QueueMode mode) {
        return new Builder(mode);
    }

    public static class Builder {
        private final ServerConfig config;

        public Builder(QueueMode mode) {
            config = new ServerConfig(mode, 50051);
        }

        public Builder port(int port) {
            config.setPort(port);
            return this;
        }

        public Builder nodeId(String nodeId) {
            config.setNodeId(nodeId);
            return this;
        }

        public Builder clusterName(String clusterName) {
            config.setClusterName(clusterName);
            return this;
        }

        public Builder discoveryMode(DiscoveryMode mode) {
            config.setDiscoveryMode(mode);
            return this;
        }

        public Builder addClusterNode(NodeConfig node) {
            config.clusterNodes.add(node);
            return this;
        }

        public Builder clusterNodes(List<NodeConfig> nodes) {
            config.setClusterNodes(nodes);
            return this;
        }

        public Builder replication(ReplicationConfig replication) {
            config.setReplication(replication);
            return this;
        }

        public ServerConfig build() {
            return config;
        }
    }

    @Override
    public String toString() {
        return "ServerConfig{" +
                "mode=" + mode +
                ", port=" + port +
                ", nodeId='" + nodeId + '\'' +
                ", clusterName='" + clusterName + '\'' +
                ", discoveryMode=" + discoveryMode +
                ", clusterNodes=" + clusterNodes +
                ", replication=" + replication +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ServerConfig that = (ServerConfig) o;
        return port == that.port &&
                mode == that.mode &&
                Objects.equals(nodeId, that.nodeId) &&
                Objects.equals(clusterName, that.clusterName) &&
                discoveryMode == that.discoveryMode &&
                Objects.equals(clusterNodes, that.clusterNodes) &&
                Objects.equals(replication, that.replication);
    }

    @Override
    public int hashCode() {
        return Objects.hash(mode, port, nodeId, clusterName, discoveryMode, clusterNodes, replication);
    }
}
