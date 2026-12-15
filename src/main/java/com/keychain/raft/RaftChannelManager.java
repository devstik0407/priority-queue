package com.keychain.raft;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Manages gRPC channels to remote nodes for Raft communication.
 * Handles connection pooling and lifecycle management.
 */
public class RaftChannelManager {
    private static final Logger logger = Logger.getLogger(RaftChannelManager.class.getName());

    private final Map<String, ManagedChannel> channels;
    private final Map<String, String> nodeAddresses;  // nodeId -> "host:port"
    private static final long CHANNEL_IDLE_TIMEOUT_MS = 5 * 60 * 1000;  // 5 minutes

    public RaftChannelManager() {
        this.channels = new ConcurrentHashMap<>();
        this.nodeAddresses = new ConcurrentHashMap<>();

        // Set JVM properties for IPv4 preference
        System.setProperty("java.net.preferIPv4Stack", "true");
        System.setProperty("java.net.preferIPv4Addresses", "true");
        logger.info("DEBUG: Configured JVM for IPv4-preferred networking. Using OkHttp transport for gRPC.");
    }

    /**
     * Register a node's address.
     */
    public void registerNode(String nodeId, String host, int port) {
        String address = host + ":" + port;
        nodeAddresses.put(nodeId, address);
        logger.info("DEBUG: Registered node " + nodeId + " at " + address);

        // Try to resolve immediately to see if resolution works
        try {
            InetAddress[] addresses = InetAddress.getAllByName(host);
            StringBuilder addrStr = new StringBuilder();
            for (InetAddress addr : addresses) {
                addrStr.append(addr.getHostAddress()).append(" ");
            }
            logger.info("DEBUG: Resolved " + host + " to: " + addrStr.toString());
        } catch (Exception e) {
            logger.warning("DEBUG: Failed to resolve " + host + ": " + e.getMessage());
        }
    }

    /**
     * Get or create a gRPC channel to a node.
     */
    public Channel getChannel(String nodeId) {
        return channels.computeIfAbsent(nodeId, id -> createChannel(id));
    }

    /**
     * Create a new gRPC channel to a node using OkHttp transport.
     * OkHttp is pure Java and doesn't have WSL2 IPv6/IPv4 compatibility issues.
     */
    private ManagedChannel createChannel(String nodeId) {
        String address = nodeAddresses.get(nodeId);
        if (address == null) {
            throw new IllegalArgumentException("Node " + nodeId + " address not registered");
        }

        String[] parts = address.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        logger.info("Creating OkHttp gRPC channel to " + nodeId + " at " + address);

        // Use OkHttp-based ManagedChannelBuilder (pure Java, no native transport issues)
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(host, port)
                .usePlaintext()  // No SSL/TLS for now (add in production)
                .keepAliveTime(30, TimeUnit.SECONDS)
                .keepAliveTimeout(10, TimeUnit.SECONDS)
                .keepAliveWithoutCalls(true)
                .maxRetryAttempts(3)
                .build();

        logger.info("Successfully created OkHttp channel to " + nodeId + " at " + host + ":" + port);
        return channel;
    }

    /**
     * Shutdown a channel to a node.
     */
    public void shutdownChannel(String nodeId) {
        ManagedChannel channel = channels.remove(nodeId);
        if (channel != null) {
            logger.info("Shutting down channel to " + nodeId);
            channel.shutdown();
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                channel.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Shutdown all channels.
     */
    public void shutdown() {
        logger.info("Shutting down all Raft channels");
        for (String nodeId : new ArrayList<>(channels.keySet())) {
            shutdownChannel(nodeId);
        }
    }

    /**
     * Check if channel to node is healthy.
     */
    public boolean isChannelHealthy(String nodeId) {
        ManagedChannel channel = channels.get(nodeId);
        if (channel == null) {
            return false;
        }
        return !channel.isShutdown() && !channel.isTerminated();
    }

    /**
     * Get channel count.
     */
    public int getChannelCount() {
        return channels.size();
    }

    /**
     * Get all registered nodes.
     */
    public Set<String> getRegisteredNodes() {
        return new HashSet<>(nodeAddresses.keySet());
    }
}
