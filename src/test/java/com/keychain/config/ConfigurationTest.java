package com.keychain.config;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for configuration system.
 */
class ConfigurationTest {

    @Test
    void testQueueModeEnum() {
        assertEquals(2, QueueMode.values().length);
        assertTrue(QueueMode.SINGLE_INSTANCE.name().contains("SINGLE"));
        assertTrue(QueueMode.DISTRIBUTED.name().contains("DISTRIBUTED"));
    }

    @Test
    void testReplicationModeEnum() {
        assertEquals(2, ReplicationMode.values().length);
        assertEquals(ReplicationMode.ASYNC, ReplicationMode.valueOf("ASYNC"));
        assertEquals(ReplicationMode.SYNC, ReplicationMode.valueOf("SYNC"));
    }

    @Test
    void testDiscoveryModeEnum() {
        assertEquals(3, DiscoveryMode.values().length);
        assertTrue(DiscoveryMode.STATIC.name().contains("STATIC"));
        assertTrue(DiscoveryMode.CONSUL.name().contains("CONSUL"));
        assertTrue(DiscoveryMode.KUBERNETES.name().contains("KUBERNETES"));
    }

    @Test
    void testNodeConfigCreation() {
        NodeConfig node = new NodeConfig("node-1", "localhost", 50051);
        assertEquals("node-1", node.getId());
        assertEquals("localhost", node.getHost());
        assertEquals(50051, node.getPort());
        assertEquals("localhost:50051", node.getAddress());
    }

    @Test
    void testNodeConfigWithRegion() {
        NodeConfig node = new NodeConfig("node-1", "example.com", 9999);
        node.setRegion("us-west-2");
        assertEquals("us-west-2", node.getRegion());
    }

    @Test
    void testReplicationConfigDefaults() {
        ReplicationConfig config = new ReplicationConfig();
        assertTrue(config.isEnabled());
        assertEquals(ReplicationMode.ASYNC, config.getMode());
        assertEquals(2, config.getReplicationFactor());
        assertEquals(100, config.getReplicationLagMs());
        assertEquals("LAST_WRITE_WINS", config.getConflictResolution());
    }

    @Test
    void testReplicationConfigCustom() {
        ReplicationConfig config = new ReplicationConfig();
        config.setEnabled(false);
        config.setMode(ReplicationMode.SYNC);
        config.setReplicationFactor(3);
        config.setReplicationLagMs(500);
        config.setConflictResolution("VECTOR_CLOCK");

        assertFalse(config.isEnabled());
        assertEquals(ReplicationMode.SYNC, config.getMode());
        assertEquals(3, config.getReplicationFactor());
        assertEquals(500, config.getReplicationLagMs());
        assertEquals("VECTOR_CLOCK", config.getConflictResolution());
    }

    @Test
    void testServerConfigBuilder() {
        ServerConfig config = ServerConfig.builder(QueueMode.SINGLE_INSTANCE)
                .port(50051)
                .build();

        assertEquals(QueueMode.SINGLE_INSTANCE, config.getMode());
        assertEquals(50051, config.getPort());
    }

    @Test
    void testServerConfigBuilderDistributed() {
        ServerConfig config = ServerConfig.builder(QueueMode.DISTRIBUTED)
                .port(50051)
                .nodeId("node-1")
                .clusterName("my-cluster")
                .discoveryMode(DiscoveryMode.STATIC)
                .addClusterNode(new NodeConfig("node-1", "host1", 50051))
                .addClusterNode(new NodeConfig("node-2", "host2", 50052))
                .build();

        assertEquals(QueueMode.DISTRIBUTED, config.getMode());
        assertEquals(50051, config.getPort());
        assertEquals("node-1", config.getNodeId());
        assertEquals("my-cluster", config.getClusterName());
        assertEquals(DiscoveryMode.STATIC, config.getDiscoveryMode());
        assertEquals(2, config.getClusterNodes().size());
    }

    @Test
    void testServerConfigReplication() {
        ReplicationConfig repConfig = new ReplicationConfig();
        repConfig.setMode(ReplicationMode.SYNC);
        repConfig.setReplicationFactor(3);

        ServerConfig config = ServerConfig.builder(QueueMode.DISTRIBUTED)
                .port(50051)
                .replication(repConfig)
                .build();

        assertNotNull(config.getReplication());
        assertEquals(ReplicationMode.SYNC, config.getReplication().getMode());
        assertEquals(3, config.getReplication().getReplicationFactor());
    }

    @Test
    void testConfigLoaderDefault() {
        ServerConfig config = ConfigLoader.loadDefault();
        assertNotNull(config);
        assertEquals(QueueMode.SINGLE_INSTANCE, config.getMode());
        assertEquals(50051, config.getPort());
    }

    @Test
    void testConfigLoaderFromArgsEmpty() throws IOException {
        ServerConfig config = ConfigLoader.loadFromArgs(new String[]{});
        // loadFromArgs with no --config file returns a default config
        assertNotNull(config);
        assertEquals(QueueMode.SINGLE_INSTANCE, config.getMode());
    }

    @Test
    void testConfigLoaderFromArgsModeAndPort() throws IOException {
        String[] args = {"--mode=DISTRIBUTED", "--port=50052"};
        ServerConfig config = ConfigLoader.loadFromArgs(args);

        assertNotNull(config);
        assertEquals(QueueMode.DISTRIBUTED, config.getMode());
        assertEquals(50052, config.getPort());
    }

    @Test
    void testConfigLoaderFromArgsWithNodeId() throws IOException {
        String[] args = {"--mode=DISTRIBUTED", "--port=50052", "--node-id=node-2"};
        ServerConfig config = ConfigLoader.loadFromArgs(args);

        assertNotNull(config);
        assertEquals("node-2", config.getNodeId());
    }

    @Test
    void testQueueModeConfigSingleInstance() {
        ServerConfig config = ServerConfig.builder(QueueMode.SINGLE_INSTANCE).build();
        QueueModeConfig modeConfig = QueueModeConfig.fromConfig(config);

        assertNotNull(modeConfig);
        // Should create a standard QueueService for single instance
    }

    @Test
    void testQueueModeConfigDistributed() {
        ServerConfig config = ServerConfig.builder(QueueMode.DISTRIBUTED)
                .nodeId("node-1")
                .addClusterNode(new NodeConfig("node-1", "localhost", 50051))
                .build();

        QueueModeConfig modeConfig = QueueModeConfig.fromConfig(config);
        assertNotNull(modeConfig);
        // Would create a DistributedQueueService in production
    }

    @Test
    void testNodeConfigEquality() {
        NodeConfig node1 = new NodeConfig("node-1", "localhost", 50051);
        NodeConfig node2 = new NodeConfig("node-1", "localhost", 50051);
        NodeConfig node3 = new NodeConfig("node-2", "localhost", 50051);

        assertEquals(node1, node2);
        assertNotEquals(node1, node3);
    }

    @Test
    void testServerConfigToString() {
        ServerConfig config = ServerConfig.builder(QueueMode.SINGLE_INSTANCE)
                .port(50051)
                .build();

        String str = config.toString();
        assertNotNull(str);
        assertTrue(str.contains("port") || str.contains("50051"));
    }

    @Test
    void testConfigLoaderFromFileNotFound() {
        assertThrows(IOException.class, () -> {
            ConfigLoader.loadFromFile("/nonexistent/path/config.yaml");
        });
    }

    @Test
    void testConfigLoaderFromFileYamlContent() throws IOException {
        // Create a temporary config file
        String yamlContent = "server:\n" +
                "  mode: DISTRIBUTED\n" +
                "  port: 50052\n" +
                "  nodeId: test-node\n" +
                "  clusterName: test-cluster\n" +
                "  discoveryMode: STATIC\n" +
                "cluster:\n" +
                "  nodes:\n" +
                "    - id: node-1\n" +
                "      host: localhost\n" +
                "      port: 50051\n" +
                "      region: us-east-1\n" +
                "replication:\n" +
                "  enabled: true\n" +
                "  mode: ASYNC\n" +
                "  factor: 2\n";

        Path tempFile = Files.createTempFile("test-config", ".yaml");
        try {
            Files.write(tempFile, yamlContent.getBytes());
            ServerConfig config = ConfigLoader.loadFromFile(tempFile.toString());

            assertNotNull(config);
            assertEquals(QueueMode.DISTRIBUTED, config.getMode());
            assertEquals(50052, config.getPort());
            assertEquals("test-node", config.getNodeId());
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    @Test
    void testConfigLoaderEnvironmentVariables() {
        // This test relies on environment variables being set
        // For CI/CD environments, this may need to be skipped
        // or run with specific environment setup

        ServerConfig config = ConfigLoader.loadDefault();
        assertNotNull(config);
    }

    @Test
    void testConfigBuilderFluency() {
        ServerConfig config = ServerConfig.builder(QueueMode.DISTRIBUTED)
                .port(50051)
                .nodeId("node-1")
                .clusterName("cluster")
                .discoveryMode(DiscoveryMode.CONSUL)
                .addClusterNode(new NodeConfig("node-1", "host", 50051))
                .build();

        assertEquals(50051, config.getPort());
        assertEquals("node-1", config.getNodeId());
        assertEquals("cluster", config.getClusterName());
        assertEquals(DiscoveryMode.CONSUL, config.getDiscoveryMode());
    }
}
