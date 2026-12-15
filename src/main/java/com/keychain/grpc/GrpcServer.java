package com.keychain.grpc;

import com.keychain.queue.QueueConfig;
import com.keychain.queue.QueueService;
import com.keychain.config.ServerConfig;
import com.keychain.config.QueueModeConfig;
import com.keychain.config.ConfigLoader;
import com.keychain.raft.RaftNode;
import com.keychain.raft.RaftChannelManager;
import com.keychain.raft.RaftTopologySync;
import com.keychain.cluster.ClusterTopology;
import com.keychain.replication.ReplicationManager;
import com.keychain.distribution.QueueRouter;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.HashSet;
import java.util.Set;

/**
 * gRPC server for Keychain Queue Service.
 * Starts a gRPC server on the specified port and provides lifecycle management.
 */
public class GrpcServer {
    private static final Logger logger = Logger.getLogger(GrpcServer.class.getName());

    private final int port;
    private final QueueService queueService;
    private final ServerConfig config;
    private Server server;
    private RaftNode raftNode;
    private RaftChannelManager channelManager;
    private RaftTopologySync topologySync;
    private ReplicationManager replicationManager;

    public GrpcServer(int port, QueueService queueService, ServerConfig config) {
        this.port = port;
        this.queueService = queueService;
        this.config = config;
    }

    /**
     * Start the gRPC server.
     */
    public void start() throws IOException {
        // Initialize Raft components if in distributed mode
        if (config.getMode() == com.keychain.config.QueueMode.DISTRIBUTED) {
            initializeRaft();
        }

        // Use NettyServerBuilder explicitly (OkHttp doesn't support servers)
        NettyServerBuilder serverBuilder = NettyServerBuilder.forPort(port)
                .addService(new QueueServiceGrpcImpl(queueService))
                .maxInboundMessageSize(16 * 1024 * 1024)  // 16MB max message size
                .addService(ProtoReflectionService.newInstance());  // Enable gRPC reflection for grpcurl

        // Add Raft consensus service if initialized
        if (raftNode != null) {
            ClusterTopology topology = QueueModeConfig.getClusterTopology();
            serverBuilder.addService(new RaftConsensusServiceImpl(raftNode, topology));
            logger.info("Raft consensus service registered");
        }

        // Add replication service if replication manager is initialized
        if (replicationManager != null) {
            serverBuilder.addService(new ReplicationServiceImpl(queueService, config.getNodeId()));
            logger.info("Replication service registered");
        }

        server = serverBuilder.build().start();

        logger.info("gRPC Server started on port " + port);

        // Add shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("Shutting down gRPC Server due to JVM shutdown");
            try {
                GrpcServer.this.stop();
            } catch (InterruptedException e) {
                logger.log(Level.SEVERE, "Error during server shutdown", e);
            }
        }));
    }

    /**
     * Initialize Raft consensus components.
     * Note: For distributed mode, this is called during start() after main() has already
     * initialized Raft components. This method handles additional initialization like
     * topology sync and replication manager.
     */
    private void initializeRaft() {
        try {
            // If Raft was already initialized in main(), use it
            raftNode = QueueModeConfig.getRaftNode();
            ClusterTopology topology = QueueModeConfig.getClusterTopology();

            if (raftNode == null || topology == null) {
                logger.info("Raft components not pre-initialized, skipping additional setup");
                return;
            }

            String nodeId = config.getNodeId();

            // Get or create channel manager
            if (channelManager == null) {
                channelManager = new RaftChannelManager();
                if (config.getClusterNodes() != null) {
                    for (com.keychain.config.NodeConfig nodeConfig : config.getClusterNodes()) {
                        if (!nodeConfig.getId().equals(nodeId)) {
                            channelManager.registerNode(
                                nodeConfig.getId(),
                                nodeConfig.getHost(),
                                nodeConfig.getPort()
                            );
                        }
                    }
                }
                raftNode.setChannelManager(channelManager);
            }

            // Create topology sync to apply Raft log entries
            topologySync = new RaftTopologySync(raftNode, topology);
            logger.info("Initialized Raft consensus for topology synchronization");

            // Initialize replication manager for queue message replication
            if (config.getReplication().isEnabled()) {
                QueueRouter router = new QueueRouter(
                    topology,
                    config.getReplication().getReplicationFactor()
                );
                replicationManager = new ReplicationManager(
                    nodeId,
                    topology,
                    router,
                    config.getReplication().getMode(),
                    config.getReplication().getReplicationFactor(),
                    config.getReplication().getReplicationLagMs()
                );
                // Set in QueueModeConfig for DistributedQueueService creation
                QueueModeConfig.setReplicationManager(replicationManager);
                logger.info("Queue replication manager initialized: mode=" +
                    config.getReplication().getMode() +
                    ", factor=" + config.getReplication().getReplicationFactor());
            } else {
                logger.info("Queue replication is disabled");
            }

        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to initialize Raft consensus", e);
            // Don't fail startup; continue in single-node mode
            raftNode = null;
            channelManager = null;
            topologySync = null;
            replicationManager = null;
        }
    }

    /**
     * Stop the gRPC server gracefully.
     */
    public void stop() throws InterruptedException {
        // Shutdown replication manager
        if (replicationManager != null) {
            replicationManager.shutdown();
            logger.info("Replication manager shut down");
        }

        // Shutdown Raft components
        if (raftNode != null) {
            raftNode.shutdown();
            logger.info("Raft node shut down");
        }
        if (channelManager != null) {
            channelManager.shutdown();
            logger.info("Channel manager shut down");
        }

        // Shutdown gRPC server
        if (server != null) {
            server.shutdown();
            if (!server.awaitTermination(30, TimeUnit.SECONDS)) {
                logger.warning("Server did not terminate in 30 seconds");
                server.shutdownNow();
                server.awaitTermination(5, TimeUnit.SECONDS);
            }
            logger.info("gRPC Server stopped");
        }
    }

    /**
     * Wait for the server to terminate.
     */
    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    /**
     * Initialize Raft components and topology for distributed mode.
     * This is called before creating the QueueService so that distributed services can use them.
     */
    private static RaftNode initializeRaftForMode(ServerConfig config) {
        if (config.getMode() != com.keychain.config.QueueMode.DISTRIBUTED) {
            return null;  // Not needed for single-instance mode
        }

        try {
            String nodeId = config.getNodeId();
            int electionTimeoutMs = 500;
            int heartbeatIntervalMs = 100;

            // Create channel manager
            RaftChannelManager channelManager = new RaftChannelManager();

            // Build set of peers
            Set<String> peers = new HashSet<>();
            if (config.getClusterNodes() != null) {
                for (com.keychain.config.NodeConfig nodeConfig : config.getClusterNodes()) {
                    if (!nodeConfig.getId().equals(nodeId)) {
                        peers.add(nodeConfig.getId());
                        channelManager.registerNode(
                            nodeConfig.getId(),
                            nodeConfig.getHost(),
                            nodeConfig.getPort()
                        );
                    }
                }
            }

            // Create Raft node
            RaftNode raftNode = new RaftNode(nodeId, peers, electionTimeoutMs, heartbeatIntervalMs);
            raftNode.setChannelManager(channelManager);
            logger.info("Created Raft node: " + nodeId + " with peers: " + peers);

            // Create cluster topology
            ClusterTopology topology = new ClusterTopology(config.getClusterName(), nodeId);
            logger.info("Creating cluster topology with " + config.getClusterNodes().size() + " nodes");
            if (config.getClusterNodes() != null) {
                for (com.keychain.config.NodeConfig nodeConfig : config.getClusterNodes()) {
                    com.keychain.cluster.NodeInfo nodeInfo = new com.keychain.cluster.NodeInfo(
                        nodeConfig.getId(),
                        nodeConfig.getHost(),
                        nodeConfig.getPort(),
                        nodeConfig.getRegion()
                    );
                    topology.addNode(nodeInfo);
                    logger.info("Added node to topology: " + nodeConfig.getId() + " at " + nodeConfig.getHost() + ":" + nodeConfig.getPort());
                }
            }
            logger.info("Cluster topology initialized with " + topology.getClusterSize() + " nodes");

            // Set the Raft node and topology in QueueModeConfig for DistributedQueueService creation
            QueueModeConfig.setRaftNode(raftNode);
            QueueModeConfig.setClusterTopology(topology);

            logger.info("Raft components initialized and registered with QueueModeConfig");
            return raftNode;
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to initialize Raft for QueueService creation", e);
            return null;
        }
    }

    /**
     * Main entry point to run the gRPC server.
     */
    public static void main(String[] args) throws IOException, InterruptedException {
        // Load configuration
        ServerConfig config;
        try {
            config = ConfigLoader.loadFromArgs(args);
            if (config == null) {
                config = ConfigLoader.loadDefault();
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "Failed to load configuration, using defaults", e);
            config = ConfigLoader.loadDefault();
        }

        logger.info("Configuration loaded: mode=" + config.getMode() +
                   ", nodeId=" + config.getNodeId() +
                   ", clusterNodes=" + config.getClusterNodes().size());
        for (com.keychain.config.NodeConfig node : config.getClusterNodes()) {
            logger.info("  Cluster node: " + node.getId() + " at " + node.getHost() + ":" + node.getPort());
        }

        // For distributed mode, initialize Raft components BEFORE creating QueueService
        // This ensures DistributedQueueService can access the topology and routing info
        RaftNode preInitializedRaft = null;
        if (config.getMode() == com.keychain.config.QueueMode.DISTRIBUTED) {
            preInitializedRaft = initializeRaftForMode(config);
        }

        // Create queue service based on configuration mode
        // For distributed mode, this will now have access to Raft and topology via QueueModeConfig
        QueueService queueService = QueueModeConfig.fromConfig(config).createService();

        // Create a few example queues
        queueService.createQueue(QueueConfig.builder("orders")
                .visibilityTimeoutMs(30_000)
                .retryLimit(3)
                .build());

        queueService.createQueue(QueueConfig.builder("payments")
                .visibilityTimeoutMs(60_000)
                .retryLimit(5)
                .build());

        queueService.createQueue(QueueConfig.builder("notifications")
                .visibilityTimeoutMs(10_000)
                .retryLimit(2)
                .build());

        // Start gRPC server
        final GrpcServer grpcServer = new GrpcServer(config.getPort(), queueService, config);
        grpcServer.start();
        System.out.println("Keychain gRPC Server started in " + config.getMode() + " mode");
        System.out.println("Server listening on port " + config.getPort());
        if (config.getMode() == com.keychain.config.QueueMode.DISTRIBUTED) {
            System.out.println("Node ID: " + config.getNodeId());
            System.out.println("Raft consensus enabled for cluster: " + config.getClusterName());
        }
        System.out.println("Created example queues: orders, payments, notifications");

        grpcServer.blockUntilShutdown();
    }
}
