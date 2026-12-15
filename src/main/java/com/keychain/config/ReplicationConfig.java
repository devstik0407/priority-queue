package com.keychain.config;

import java.util.Objects;

/**
 * Configuration for replication settings (only used in DISTRIBUTED mode).
 */
public class ReplicationConfig {
    private boolean enabled;
    private ReplicationMode mode;
    private int replicationFactor;  // Number of replicas
    private long replicationLagMs;  // Max acceptable lag in milliseconds
    private String conflictResolution;  // e.g., "LAST_WRITE_WINS"

    // Constructors
    public ReplicationConfig() {
        this.enabled = true;
        this.mode = ReplicationMode.ASYNC;
        this.replicationFactor = 2;
        this.replicationLagMs = 100;  // 100ms max lag
        this.conflictResolution = "LAST_WRITE_WINS";
    }

    public ReplicationConfig(ReplicationMode mode, int replicationFactor) {
        this.enabled = true;
        this.mode = mode;
        this.replicationFactor = replicationFactor;
        this.replicationLagMs = 100;
        this.conflictResolution = "LAST_WRITE_WINS";
    }

    // Getters
    public boolean isEnabled() {
        return enabled;
    }

    public ReplicationMode getMode() {
        return mode;
    }

    public int getReplicationFactor() {
        return replicationFactor;
    }

    public long getReplicationLagMs() {
        return replicationLagMs;
    }

    public String getConflictResolution() {
        return conflictResolution;
    }

    // Setters
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public void setMode(ReplicationMode mode) {
        this.mode = mode;
    }

    public void setReplicationFactor(int replicationFactor) {
        this.replicationFactor = replicationFactor;
    }

    public void setReplicationLagMs(long replicationLagMs) {
        this.replicationLagMs = replicationLagMs;
    }

    public void setConflictResolution(String conflictResolution) {
        this.conflictResolution = conflictResolution;
    }

    @Override
    public String toString() {
        return "ReplicationConfig{" +
                "enabled=" + enabled +
                ", mode=" + mode +
                ", replicationFactor=" + replicationFactor +
                ", replicationLagMs=" + replicationLagMs +
                ", conflictResolution='" + conflictResolution + '\'' +
                '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ReplicationConfig that = (ReplicationConfig) o;
        return enabled == that.enabled &&
                replicationFactor == that.replicationFactor &&
                replicationLagMs == that.replicationLagMs &&
                mode == that.mode &&
                Objects.equals(conflictResolution, that.conflictResolution);
    }

    @Override
    public int hashCode() {
        return Objects.hash(enabled, mode, replicationFactor, replicationLagMs, conflictResolution);
    }
}
