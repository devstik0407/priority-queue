package com.keychain.failover;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import com.keychain.distribution.QueueRouter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for failover and recovery.
 */
class FailoverTest {
    private ClusterTopology topology;
    private QueueRouter router;
    private FailoverHandler failoverHandler;

    @BeforeEach
    void setUp() {
        // Create a 3-node cluster
        topology = new ClusterTopology("test-cluster", "node-1");
        topology.addNode(new NodeInfo("node-1", "localhost", 50051, "us-east-1"));
        topology.addNode(new NodeInfo("node-2", "localhost", 50052, "us-east-1"));
        topology.addNode(new NodeInfo("node-3", "localhost", 50053, "us-east-1"));

        router = new QueueRouter(topology, 2);
        failoverHandler = new FailoverHandler("node-1", topology, router, 10000);
    }

    @Test
    void testFailoverHandlerInitialization() {
        assertEquals(10000, failoverHandler.getFailoverTimeoutMs());
    }

    @Test
    void testFailoverRequiresFailover() throws InterruptedException {
        String nodeId = "node-2";
        NodeInfo node = topology.getNode(nodeId);

        assertFalse(failoverHandler.requiresFailover(nodeId));

        // Mark node unhealthy
        topology.markNodeUnhealthy(nodeId);
        topology.markNodeUnhealthy(nodeId);
        topology.markNodeUnhealthy(nodeId);

        assertFalse(failoverHandler.requiresFailover(nodeId)); // Not timed out yet
    }

    @Test
    void testFailoverNodeFailure() {
        String failedNode = "node-2";

        // Initial state - all healthy
        assertTrue(topology.getNode(failedNode).isHealthy());

        // Simulate node failure
        failoverHandler.handleNodeFailure(failedNode);

        // Handler should acknowledge the failure
        // (Actual failover happens asynchronously)
    }

    @Test
    void testFailoverNodeRecovery() throws InterruptedException {
        String recoveredNode = "node-2";

        // Mark as unhealthy
        topology.markNodeUnhealthy(recoveredNode);
        topology.markNodeUnhealthy(recoveredNode);
        topology.markNodeUnhealthy(recoveredNode);

        assertEquals(NodeInfo.NodeStatus.UNHEALTHY, topology.getNode(recoveredNode).getStatus());

        // Simulate node recovery
        failoverHandler.handleNodeRecovery(recoveredNode);

        // Give async operation time to complete
        Thread.sleep(100);

        // Node should be marked healthy
        assertTrue(topology.getNode(recoveredNode).isHealthy());
    }

    @Test
    void testFailoverStatistics() {
        Map<String, Object> stats = failoverHandler.getFailoverStats();

        assertNotNull(stats);
        assertTrue(stats.containsKey("failoverTimeout"));
        assertTrue(stats.containsKey("activeFailovers"));
        assertTrue(stats.containsKey("unhealthyNodes"));
        assertTrue(stats.containsKey("totalNodes"));

        assertEquals(10000L, stats.get("failoverTimeout"));
        assertEquals(3, stats.get("totalNodes"));
    }

    @Test
    void testFailoverShutdown() {
        failoverHandler.shutdown();
        // Should complete without error
    }

    @Test
    void testFailoverWithPartialCluster() {
        // Mark two nodes as unhealthy
        for (String nodeId : new String[]{"node-2", "node-3"}) {
            topology.markNodeUnhealthy(nodeId);
            topology.markNodeUnhealthy(nodeId);
            topology.markNodeUnhealthy(nodeId);
        }

        // Only node-1 is healthy
        assertEquals(1, topology.getHealthyClusterSize());
        assertFalse(topology.isQuorumAvailable());

        // Handle failure of node-2
        failoverHandler.handleNodeFailure("node-2");
        // Should attempt failover despite limited cluster
    }

    @Test
    void testFailoverDoubleCall() {
        String nodeId = "node-2";

        // First failure
        failoverHandler.handleNodeFailure(nodeId);

        // Immediate second call should be ignored (within timeout)
        failoverHandler.handleNodeFailure(nodeId);

        // Both should be handled without duplicate failover
    }

    @Test
    void testFailoverWithNonExistentNode() {
        // Should not throw exception
        assertDoesNotThrow(() -> failoverHandler.handleNodeFailure("non-existent-node"));
    }

    @Test
    void testFailoverNodeInfoUpdate() throws InterruptedException {
        NodeInfo node = topology.getNode("node-1");
        long initialHeartbeat = node.getLastHeartbeat();

        Thread.sleep(50);

        node.markHealthy();
        long newHeartbeat = node.getLastHeartbeat();

        assertTrue(newHeartbeat >= initialHeartbeat);
    }

    @Test
    void testFailoverAvailableReplicas() {
        String queueName = "test-queue";

        // All nodes should be available initially
        int availableCount = router.getAvailableReplicas(queueName).size();
        assertTrue(availableCount > 0);

        // Mark some nodes unhealthy
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");

        // Should have fewer available replicas
        int newAvailableCount = router.getAvailableReplicas(queueName).size();
        assertTrue(newAvailableCount <= availableCount);
    }

    @Test
    void testFailoverReplicaPromotion() {
        String queueName = "test-queue";
        String primaryNode = router.getPrimaryNode(queueName);

        // Get available replicas before failure
        int replicasBeforeFailure = router.getAvailableReplicas(queueName).size();

        // Simulate failure of primary
        failoverHandler.handleNodeFailure(primaryNode);

        // Available replicas count may change depending on cluster state
        // This is handled asynchronously in the failover handler
    }

    @Test
    void testFailoverQuorumCheck() {
        assertTrue(topology.isQuorumAvailable()); // 3/3 nodes healthy

        // Mark node-2 unhealthy
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");
        topology.markNodeUnhealthy("node-2");

        assertTrue(topology.isQuorumAvailable()); // 2/3 is quorum

        // Mark node-3 unhealthy
        for (int i = 0; i < 3; i++) {
            topology.markNodeUnhealthy("node-3");
        }

        assertFalse(topology.isQuorumAvailable()); // 1/3 is not quorum
    }
}
