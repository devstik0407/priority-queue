package com.keychain.config;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Configuration for a single node in the cluster.
 */
public class NodeConfig {
    private String id;
    private String host;
    private int port;
    private String region;  // For geo-replication
    private Map<String, String> metadata;

    // Constructors
    public NodeConfig() {
        this.metadata = new HashMap<>();
    }

    public NodeConfig(String id, String host, int port) {
        this.id = id;
        this.host = host;
        this.port = port;
        this.metadata = new HashMap<>();
    }

    public NodeConfig(String id, String host, int port, String region) {
        this.id = id;
        this.host = host;
        this.port = port;
        this.region = region;
        this.metadata = new HashMap<>();
    }

    // Getters
    public String getId() {
        return id;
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

    public Map<String, String> getMetadata() {
        return metadata;
    }

    public String getAddress() {
        return host + ":" + port;
    }

    // Setters
    public void setId(String id) {
        this.id = id;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public void setMetadata(Map<String, String> metadata) {
        this.metadata = metadata;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        NodeConfig that = (NodeConfig) o;
        return port == that.port &&
                Objects.equals(id, that.id) &&
                Objects.equals(host, that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, host, port);
    }

    @Override
    public String toString() {
        return "NodeConfig{" +
                "id='" + id + '\'' +
                ", host='" + host + '\'' +
                ", port=" + port +
                ", region='" + region + '\'' +
                '}';
    }
}
