package com.keychain.cluster;

import com.keychain.config.*;
import com.keychain.distribution.ConsistentHash;
import com.keychain.distribution.QueueRouter;
import com.keychain.replication.ReplicationException;
import com.keychain.replication.ReplicationManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for cluster topology, consistent hashing, and routing.
 */
class ClusterIntegrationTest {
    private ClusterTopology topology;
    private QueueRouter router;

    @BeforeEach
    void setUp() {
        // Create a 3-node cluster topology
        topology = new ClusterTopology("test-cluster", "node-1");

        topology.addNode(new NodeInfo("node-1", "localhost", 50051, "us-east-1"));
        topology.addNode(new NodeInfo("node-2", "localhost", 50052, "us-east-1"));
        topology.addNode(new NodeInfo("node-3", "localhost", 50053, "us-east-1"));

        // Create router with replication factor 2
        router = new QueueRouter(topology, 2);
    }

    @Test
    void testClusterTopologyInitialization() {
        assertEquals(3, topology.getClusterSize());
        assertEquals(3, topology.getHealthyClusterSize());
        assertTrue(topology.isQuorumAvailable());
        assertEquals("test-cluster", topology.getClusterName());
        assertEquals("node-1", topology.getLocalNodeId());
    }

    @Test
    void testNodeStatusTransitions() {
        NodeInfo node = topology.getNode("node-2");
        assertNotNull(node);

        // Initially healthy
        assertTrue(node.isHealthy());
        assertEquals(NodeInfo.NodeStatus.HEALTHY, node.getStatus());

        // Mark unhealthy
        topology.markNodeUnhealthy("node-2");
        assertEquals(1, node.getConsecutiveFailures());

        // Mark unhealthy again
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");

        // After 3 failures, should be UNHEALTHY
        assertEquals(NodeInfo.NodeStatus.UNHEALTHY, node.getStatus());
        assertFalse(node.isHealthy());
        assertFalse(node.isAvailable()); // No longer available after marked unhealthy

        // Mark as recovering
        topology.markNodeRecovering("node-2");
        assertEquals(NodeInfo.NodeStatus.RECOVERING, node.getStatus());
        assertTrue(node.isAvailable());

        // Mark healthy again
        topology.markNodeHealthy("node-2");
        assertEquals(NodeInfo.NodeStatus.HEALTHY, node.getStatus());
        assertEquals(0, node.getConsecutiveFailures());
    }

    @Test
    void testConsistentHashingDistribution() {
        ConsistentHash<String> hash = new ConsistentHash<>();

        // Add nodes to hash ring
        hash.addNode("node-1");
        hash.addNode("node-2");
        hash.addNode("node-3");

        // Test that the same queue always maps to the same node
        String queue1Primary = hash.getNode("orders");
        for (int i = 0; i < 10; i++) {
            assertEquals(queue1Primary, hash.getNode("orders"));
        }

        // Different queues can map to different nodes
        String queue2Primary = hash.getNode("payments");
        // May or may not be the same node, but should be consistent

        // Verify replica nodes
        List<String> replicas = hash.getNodes("orders", 2);
        assertEquals(2, replicas.size());
        assertTrue(replicas.contains(queue1Primary));
    }

    @Test
    void testConsistentHashingRebalancing() {
        ConsistentHash<String> hash = new ConsistentHash<>();
        hash.addNode("node-1");
        hash.addNode("node-2");

        String queueA = "queue-A";
        String primaryBefore = hash.getNode(queueA);

        // Add a third node
        hash.addNode("node-3");

        // The primary assignment might change due to rebalancing
        String primaryAfter = hash.getNode(queueA);

        // Both should be valid nodes
        assertNotNull(primaryBefore);
        assertNotNull(primaryAfter);

        // Load should be reasonably distributed
        assertEquals(3, hash.getNodeCount());
    }

    @Test
    void testQueueRouting() {
        // Test primary node assignment
        String queue1 = "orders";
        String primary1 = router.getPrimaryNode(queue1);
        assertNotNull(primary1);
        assertTrue(router.isPrimaryNode(queue1, primary1));
        assertFalse(router.isPrimaryNode(queue1, "non-existent"));

        // Test replica assignment
        List<String> replicas = router.getReplicaNodes(queue1);
        assertEquals(2, replicas.size()); // Replication factor = 2
        assertTrue(replicas.contains(primary1));

        // Test secondary nodes
        List<String> secondary = router.getSecondaryNodes(queue1);
        assertTrue(secondary.size() <= 1); // May have 0 or 1 secondary

        // Test replica position
        int primaryPos = router.getReplicaPosition(queue1, primary1);
        assertEquals(0, primaryPos); // Primary is at position 0
    }

    @Test
    void testQuorumAvailability() {
        assertTrue(topology.isQuorumAvailable()); // All 3 healthy

        // Mark one node unhealthy
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");

        assertEquals(2, topology.getHealthyClusterSize());
        assertTrue(topology.isQuorumAvailable()); // 2/3 is quorum

        // Mark another node unhealthy
        for (int i = 0; i < 3; i++) {
            topology.markNodeUnhealthy("node-3");
        }

        assertEquals(1, topology.getHealthyClusterSize());
        assertFalse(topology.isQuorumAvailable()); // 1/3 is not quorum
    }

    @Test
    void testNodeInfoTimestamps() throws InterruptedException {
        NodeInfo node = topology.getNode("node-1");
        long lastHeartbeat = node.getLastHeartbeat();

        Thread.sleep(50);  // Wait for clock to advance

        node.markHealthy();
        long newHeartbeat = node.getLastHeartbeat();

        assertTrue(newHeartbeat >= lastHeartbeat, "New heartbeat should be >= old heartbeat");
        assertTrue(node.getTimeSinceLastHeartbeat() >= 0);
    }

    @Test
    void testTopologyFromServerConfig() {
        ServerConfig config = ServerConfig.builder(QueueMode.DISTRIBUTED)
                .port(50051)
                .nodeId("test-node")
                .clusterName("my-cluster")
                .addClusterNode(new NodeConfig("node-1", "host1", 50051))
                .addClusterNode(new NodeConfig("node-2", "host2", 50052))
                .build();

        ClusterTopology topology = ClusterTopology.fromServerConfig(config);
        assertEquals("my-cluster", topology.getClusterName());
        assertEquals("test-node", topology.getLocalNodeId());
        assertEquals(2, topology.getClusterSize());
        assertTrue(topology.isInitialized());
    }

    @Test
    void testNodeLoadDistribution() {
        ConsistentHash<String> hash = new ConsistentHash<>();
        hash.addNode("node-1");
        hash.addNode("node-2");
        hash.addNode("node-3");

        var loadDistribution = hash.getLoadDistribution();

        // All nodes should have positive load
        assertTrue(loadDistribution.values().stream().allMatch(load -> load > 0));

        // Total virtual nodes should equal 3 * 160 (default virtual nodes per physical node)
        int totalLoad = loadDistribution.values().stream().mapToInt(Integer::intValue).sum();
        assertEquals(3 * 160, totalLoad);
    }

    @Test
    void testConsistentHashEmptyRing() {
        ConsistentHash<String> hash = new ConsistentHash<>();
        assertNull(hash.getNode("any-queue"));
        assertTrue(hash.isEmpty());
    }

    @Test
    void testNodeInfoAddressFormat() {
        NodeInfo node = new NodeInfo("test-node", "example.com", 9999, "us-west");
        assertEquals("example.com:9999", node.getAddress());
    }
}
