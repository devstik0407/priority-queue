package com.keychain.config;

/**
 * Enum representing the replication mode (only used in DISTRIBUTED mode).
 */
public enum ReplicationMode {
    /**
     * Asynchronous replication: Write returns immediately after primary ack.
     * Replicas updated in background.
     * Trade-off: Lower latency, eventual consistency.
     * Recommended for: Most workloads.
     */
    ASYNC,

    /**
     * Synchronous replication: Write returns after all replicas ack.
     * Trade-off: Higher latency, strong consistency.
     * Recommended for: Critical financial transactions.
     */
    SYNC
}
