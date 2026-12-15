package com.keychain.config;

/**
 * Enum representing the operational mode of the queue service.
 */
public enum QueueMode {
    /**
     * Single-instance mode: All queues run on a single node.
     * No network communication required.
     * Optimal for: Development, testing, single-server deployments.
     */
    SINGLE_INSTANCE,

    /**
     * Distributed mode: Queues are distributed across multiple nodes.
     * Includes replication, failover, and cluster management.
     * Optimal for: High availability, scalability, geographic distribution.
     */
    DISTRIBUTED
}
