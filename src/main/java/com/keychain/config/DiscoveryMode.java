package com.keychain.config;

/**
 * Enum representing the node discovery mode (only used in DISTRIBUTED mode).
 */
public enum DiscoveryMode {
    /**
     * Static discovery: Nodes are configured in YAML/properties file.
     * Recommended for: Development, testing, stable deployments.
     */
    STATIC,

    /**
     * Consul discovery: Nodes are discovered from Consul service registry.
     * Recommended for: Production with Consul infrastructure.
     */
    CONSUL,

    /**
     * Kubernetes discovery: Nodes are discovered via Kubernetes API.
     * Recommended for: Kubernetes deployments.
     */
    KUBERNETES
}
