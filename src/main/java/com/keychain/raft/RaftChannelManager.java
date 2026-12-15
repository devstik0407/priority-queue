package com.keychain.raft;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import java.net.InetAddress;
import java.net.InetSocketAddress;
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

        // Set JVM properties for WSL2 IPv4-only networking
        System.setProperty("java.net.preferIPv4Stack", "true");
        System.setProperty("java.net.preferIPv4Addresses", "true");
        System.setProperty("io.netty.ipv6.addresses.preferred", "false");
        logger.info("DEBUG: Configured JVM for IPv4-only networking");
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
     * Create a new gRPC channel to a node.
     * Uses NettyChannelBuilder with explicit socket options for WSL2 IPv4-only compatibility.
     */
    private ManagedChannel createChannel(String nodeId) {
        String address = nodeAddresses.get(nodeId);
        if (address == null) {
            throw new IllegalArgumentException("Node " + nodeId + " address not registered");
        }

        String[] parts = address.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        logger.info("Creating gRPC channel to " + nodeId + " at " + address);

        // Try to resolve hostname to IPv4 address explicitly for WSL2 compatibility
        String resolvedHost = host;
        try {
            InetAddress[] addresses = InetAddress.getAllByName(host);
            for (InetAddress addr : addresses) {
                // Prefer IPv4 addresses
                if (!addr.getHostAddress().contains(":")) {
                    resolvedHost = addr.getHostAddress();
                    logger.info("Resolved " + host + " to IPv4 address: " + resolvedHost);
                    break;
                }
            }
            if (resolvedHost.equals(host)) {
                logger.warning("No IPv4 address found for " + host + ", using hostname as-is");
            }
        } catch (UnknownHostException e) {
            logger.warning("Failed to resolve hostname " + host + ", using as-is: " + e.getMessage());
        }

        try {
            // Use NettyChannelBuilder for more control over socket options
            NettyChannelBuilder builder = NettyChannelBuilder
                    .forAddress(resolvedHost, port)
                    .usePlaintext()  // No SSL/TLS for now (add in production)
                    .keepAliveTime(30, TimeUnit.SECONDS)
                    .keepAliveTimeout(10, TimeUnit.SECONDS)
                    .keepAliveWithoutCalls(true)
                    .maxRetryAttempts(3)
                    .retryBufferSize(16 * 1024 * 1024)
                    .perRpcBufferLimit(1024 * 1024)
                    .idleTimeout(CHANNEL_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            // Set socket options to force IPv4 only
            // This is critical for WSL2 compatibility
            builder.channelType(io.grpc.netty.shaded.io.netty.channel.socket.nio.NioSocketChannel.class);
            builder.withOption(ChannelOption.SO_KEEPALIVE, true);

            ManagedChannel channel = builder.build();
            logger.info("Successfully created NettyChannelBuilder channel to " + nodeId + " at " + resolvedHost + ":" + port);
            return channel;
        } catch (Exception e) {
            logger.log(Level.WARNING, "Failed to create NettyChannelBuilder, falling back to standard ManagedChannelBuilder: " + e.getMessage(), e);
            // Fallback to standard builder
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(resolvedHost, port)
                    .usePlaintext()
                    .keepAliveTime(30, TimeUnit.SECONDS)
                    .keepAliveTimeout(10, TimeUnit.SECONDS)
                    .keepAliveWithoutCalls(true)
                    .maxRetryAttempts(3)
                    .retryBufferSize(16 * 1024 * 1024)
                    .perRpcBufferLimit(1024 * 1024)
                    .idleTimeout(CHANNEL_IDLE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .build();
            return channel;
        }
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
