package com.keychain.config;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import com.keychain.distribution.QueueRouter;
import com.keychain.queue.DistributedQueueService;
import com.keychain.queue.QueueService;
import com.keychain.raft.RaftNode;
import com.keychain.replication.ReplicationManager;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

/**
 * Factory class that creates the appropriate QueueService based on the configured mode.
 * Handles both single-instance and distributed modes transparently.
 */
public class QueueModeConfig {
    private static final Logger logger = Logger.getLogger(QueueModeConfig.class.getName());

    private final QueueMode mode;
    private final ServerConfig serverConfig;

    // References for distributed mode components (set by external code like GrpcServer)
    private static final AtomicReference<RaftNode> raftNodeRef = new AtomicReference<>(null);
    private static final AtomicReference<ClusterTopology> topologyRef = new AtomicReference<>(null);
    private static final AtomicReference<ReplicationManager> replicationManagerRef = new AtomicReference<>(null);

    private QueueModeConfig(QueueMode mode) {
        this.mode = mode;
        this.serverConfig = null;
    }

    private QueueModeConfig(QueueMode mode, ServerConfig config) {
        this.mode = mode;
        this.serverConfig = config;
    }

    /**
     * Create a single-instance mode configuration.
     */
    public static QueueModeConfig singleInstance() {
        return new QueueModeConfig(QueueMode.SINGLE_INSTANCE);
    }

    /**
     * Create a distributed mode configuration.
     */
    public static QueueModeConfig distributed(ServerConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("ServerConfig cannot be null for distributed mode");
        }
        if (config.getMode() != QueueMode.DISTRIBUTED) {
            throw new IllegalArgumentException("ServerConfig mode must be DISTRIBUTED");
        }
        return new QueueModeConfig(QueueMode.DISTRIBUTED, config);
    }

    /**
     * Create configuration from an existing ServerConfig.
     */
    public static QueueModeConfig fromConfig(ServerConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("ServerConfig cannot be null");
        }
        return new QueueModeConfig(config.getMode(), config);
    }

    /**
     * Create the appropriate QueueService based on the configured mode.
     * Returns QueueService for single-instance or DistributedQueueService for distributed.
     *
     * For distributed mode, requires that setRaftNode() and setClusterTopology() have been called
     * to initialize the Raft consensus engine and cluster topology.
     */
    public QueueService createService() {
        if (mode == QueueMode.SINGLE_INSTANCE) {
            logger.info("Creating single-instance QueueService");
            return new QueueService();
        } else if (mode == QueueMode.DISTRIBUTED) {
            if (serverConfig == null) {
                throw new IllegalStateException("ServerConfig required for distributed mode");
            }

            // Get Raft node and topology from external initialization (e.g., GrpcServer)
            RaftNode raftNode = raftNodeRef.get();
            ClusterTopology topology = topologyRef.get();

            if (raftNode == null || topology == null) {
                logger.warning("Raft node or topology not initialized for distributed mode. " +
                    "Falling back to single-instance QueueService. " +
                    "Ensure setRaftNode() and setClusterTopology() are called before createService().");
                return new QueueService();
            }

            // Create queue router for consistent hashing
            String nodeId = serverConfig.getNodeId();
            if (nodeId == null || nodeId.isEmpty()) {
                throw new IllegalStateException("Node ID required for distributed mode");
            }

            int replicationFactor = serverConfig.getReplication().getReplicationFactor();

            QueueRouter router = new QueueRouter(topology, replicationFactor);

            // Get replication manager
            ReplicationManager replicationManager = replicationManagerRef.get();

            // Create and return DistributedQueueService
            DistributedQueueService service = new DistributedQueueService(
                nodeId,
                raftNode,
                router,
                topology,
                replicationManager
            );

            logger.info("Created DistributedQueueService for node: " + nodeId +
                ", replication factor: " + replicationFactor +
                ", replication mode: " + serverConfig.getReplication().getMode());

            return service;
        } else {
            throw new IllegalArgumentException("Unknown queue mode: " + mode);
        }
    }

    /**
     * Set the Raft node for distributed mode.
     * This should be called by GrpcServer or similar components during initialization.
     */
    public static void setRaftNode(RaftNode raftNode) {
        raftNodeRef.set(raftNode);
        logger.fine("Raft node set for QueueModeConfig");
    }

    /**
     * Set the cluster topology for distributed mode.
     * This should be called by GrpcServer or similar components during initialization.
     */
    public static void setClusterTopology(ClusterTopology topology) {
        topologyRef.set(topology);
        logger.fine("Cluster topology set for QueueModeConfig");
    }

    /**
     * Get the current Raft node (for testing or debugging).
     */
    public static RaftNode getRaftNode() {
        return raftNodeRef.get();
    }

    /**
     * Get the current cluster topology (for testing or debugging).
     */
    public static ClusterTopology getClusterTopology() {
        return topologyRef.get();
    }

    /**
     * Set the replication manager for distributed mode.
     * This should be called by GrpcServer or similar components during initialization.
     */
    public static void setReplicationManager(ReplicationManager replicationManager) {
        replicationManagerRef.set(replicationManager);
        logger.fine("Replication manager set for QueueModeConfig");
    }

    /**
     * Get the current replication manager (for testing or debugging).
     */
    public static ReplicationManager getReplicationManager() {
        return replicationManagerRef.get();
    }

    // Getters
    public QueueMode getMode() {
        return mode;
    }

    public ServerConfig getServerConfig() {
        return serverConfig;
    }

    @Override
    public String toString() {
        return "QueueModeConfig{" +
                "mode=" + mode +
                ", serverConfig=" + serverConfig +
                '}';
    }
}
