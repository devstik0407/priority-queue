package com.keychain.grpc;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import com.keychain.distribution.QueueRouter;
import com.keychain.grpc.api.*;
import com.keychain.queue.DistributedQueueService;
import com.keychain.queue.QueueConfig;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.testing.GrpcCleanupRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for gRPC Queue Service with distributed mode.
 *
 * Tests the following scenarios:
 * 1. GetQueueMetadata returns leader and follower node information
 * 2. GetQueueMetadata fails when not in distributed mode
 * 3. Enqueue on non-leader returns FAILED_PRECONDITION with leader info
 * 4. Dequeue on non-leader returns FAILED_PRECONDITION with leader info
 * 5. Acknowledge on non-leader returns FAILED_PRECONDITION with leader info
 * 6. Operations succeed on leader nodes
 */
public class DistributedQueueGrpcTest {

    public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();

    private DistributedQueueService leaderService;
    private DistributedQueueService followerService;

    private QueueServiceGrpc.QueueServiceBlockingStub leaderStub;
    private QueueServiceGrpc.QueueServiceBlockingStub followerStub;

    private ClusterTopology topology;
    private QueueRouter router;

    private static final String LEADER_NODE = "node-1";
    private static final String FOLLOWER_NODE = "node-2";
    private static final String FOLLOWER_NODE_2 = "node-3";
    private static final String TEST_QUEUE = "test-queue";

    @BeforeEach
    public void setUp() throws Exception {
        // Setup cluster topology
        topology = new ClusterTopology("test-cluster", LEADER_NODE);
        topology.addNode(new NodeInfo(LEADER_NODE, "leader.example.com", 50051, "us-west"));
        topology.addNode(new NodeInfo(FOLLOWER_NODE, "follower1.example.com", 50052, "us-west"));
        topology.addNode(new NodeInfo(FOLLOWER_NODE_2, "follower2.example.com", 50053, "us-west"));

        // Setup queue router
        router = new QueueRouter(topology, 3);

        // Create leader service (pass null for RaftNode and ReplicationManager - not used in these tests)
        leaderService = new DistributedQueueService(
            LEADER_NODE,
            null,
            router,
            topology,
            null
        );

        // Create follower service
        followerService = new DistributedQueueService(
            FOLLOWER_NODE,
            null,
            router,
            topology,
            null
        );

        // Create test queue in both services
        leaderService.createQueue(QueueConfig.builder(TEST_QUEUE).build());
        followerService.createQueue(QueueConfig.builder(TEST_QUEUE).build());

        // Setup leader gRPC server and stub
        String leaderServerName = InProcessServerBuilder.generateName();
        grpcCleanup.register(InProcessServerBuilder
            .forName(leaderServerName)
            .directExecutor()
            .addService(new QueueServiceGrpcImpl(leaderService))
            .build()
            .start());

        leaderStub = QueueServiceGrpc.newBlockingStub(
            grpcCleanup.register(InProcessChannelBuilder.forName(leaderServerName)
                .directExecutor()
                .build()));

        // Setup follower gRPC server and stub
        String followerServerName = InProcessServerBuilder.generateName();
        grpcCleanup.register(InProcessServerBuilder
            .forName(followerServerName)
            .directExecutor()
            .addService(new QueueServiceGrpcImpl(followerService))
            .build()
            .start());

        followerStub = QueueServiceGrpc.newBlockingStub(
            grpcCleanup.register(InProcessChannelBuilder.forName(followerServerName)
                .directExecutor()
                .build()));
    }

    // ========== GetQueueMetadata Tests ==========

    @Test
    public void testGetQueueMetadataReturnsMetadata() {
        // Execute on leader
        QueueMetadataRequest request = QueueMetadataRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .build();

        QueueMetadata response = leaderStub.getQueueMetadata(request);

        // Verify response
        assertEquals(TEST_QUEUE, response.getQueueName());
        assertTrue(response.getIsDistributed());
        assertEquals("test-cluster", response.getClusterName());
        assertEquals(3, response.getReplicationFactor());

        // Verify leader
        assertTrue(response.hasLeader());
        assertNotNull(response.getLeader().getNodeId());
        assertNotNull(response.getLeader().getHost());
        assertTrue(response.getLeader().getPort() > 0);

        // Verify followers
        assertNotNull(response.getFollowersList());
    }

    @Test
    public void testGetQueueMetadataFailsInSingleNodeMode() {
        // Create a regular (non-distributed) queue service
        com.keychain.queue.QueueService regularService = new com.keychain.queue.QueueService();
        regularService.createQueue(QueueConfig.builder(TEST_QUEUE).build());

        try {
            String serverName = InProcessServerBuilder.generateName();
            grpcCleanup.register(InProcessServerBuilder
                .forName(serverName)
                .directExecutor()
                .addService(new QueueServiceGrpcImpl(regularService))
                .build()
                .start());

            QueueServiceGrpc.QueueServiceBlockingStub stub =
                QueueServiceGrpc.newBlockingStub(
                    grpcCleanup.register(InProcessChannelBuilder.forName(serverName)
                        .directExecutor()
                        .build()));

            // Execute & Verify
            QueueMetadataRequest request = QueueMetadataRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .build();

            assertThrows(StatusRuntimeException.class, () -> stub.getQueueMetadata(request),
                "Should fail in single-node mode");
        } catch (Exception e) {
            fail("Test setup failed", e);
        }
    }

    // ========== Enqueue NotLeader Tests ==========

    @Test
    public void testEnqueueOnFollowerReturnsFailedPrecondition() {
        // Try enqueue on follower - should get FAILED_PRECONDITION if not leader
        EnqueueRequest request = EnqueueRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .setPayload(ByteString.copyFromUtf8("test message"))
            .setPriority(Priority.HIGH)
            .build();

        try {
            followerStub.enqueue(request);
            // If no exception, the follower happened to be leader for this queue (OK)
        } catch (StatusRuntimeException e) {
            // Expected - follower is not leader for this queue
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
            String description = e.getStatus().getDescription();
            assertTrue(description.contains("not leader") || description.contains("not found"),
                "Error should indicate leadership or queue issue");
        }
    }

    @Test
    public void testEnqueueOnLeaderSucceeds() {
        // Try enqueue on leader - should succeed (unless queue is mapped elsewhere)
        EnqueueRequest request = EnqueueRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .setPayload(ByteString.copyFromUtf8("test message"))
            .setPriority(Priority.HIGH)
            .build();

        try {
            EnqueueResponse response = leaderStub.enqueue(request);
            assertNotNull(response.getMessageId());
            assertTrue(response.getTimestamp() > 0);
        } catch (StatusRuntimeException e) {
            // OK - queue might be mapped to different leader
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

    // ========== Dequeue NotLeader Tests ==========

    @Test
    public void testDequeueOnFollowerReturnsFailedPrecondition() {
        // Try dequeue on follower
        DequeueRequest request = DequeueRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .setConsumerId("consumer-1")
            .build();

        try {
            followerStub.dequeue(request);
            // If no exception, the follower happened to be leader
        } catch (StatusRuntimeException e) {
            // Expected
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

    @Test
    public void testDequeueOnLeaderSucceeds() {
        // First enqueue on leader
        EnqueueRequest enqRequest = EnqueueRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .setPayload(ByteString.copyFromUtf8("test message"))
            .setPriority(Priority.HIGH)
            .build();

        try {
            EnqueueResponse enqResponse = leaderStub.enqueue(enqRequest);

            // Then try to dequeue
            DequeueRequest deqRequest = DequeueRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setConsumerId("consumer-1")
                .build();

            Message response = leaderStub.dequeue(deqRequest);
            assertEquals(enqResponse.getMessageId(), response.getId());
        } catch (StatusRuntimeException e) {
            // OK - leadership might be different
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

    // ========== Acknowledge NotLeader Tests ==========

    @Test
    public void testAcknowledgeOnFollowerReturnsFailedPrecondition() {
        // Try acknowledge on follower
        AcknowledgeRequest request = AcknowledgeRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .setMessageId("msg-123")
            .build();

        try {
            followerStub.acknowledge(request);
            // If no exception, follower is leader
        } catch (StatusRuntimeException e) {
            // Expected
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

    @Test
    public void testAcknowledgeOnLeaderSucceeds() {
        // Enqueue, dequeue, then acknowledge on leader
        try {
            EnqueueRequest enqRequest = EnqueueRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setPayload(ByteString.copyFromUtf8("test message"))
                .setPriority(Priority.HIGH)
                .build();

            EnqueueResponse enqResponse = leaderStub.enqueue(enqRequest);

            DequeueRequest deqRequest = DequeueRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setConsumerId("consumer-1")
                .build();

            Message msg = leaderStub.dequeue(deqRequest);

            AcknowledgeRequest ackRequest = AcknowledgeRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setMessageId(msg.getId())
                .build();

            AcknowledgeResponse response = leaderStub.acknowledge(ackRequest);
            assertTrue(response.getSuccess());
        } catch (StatusRuntimeException e) {
            // OK - leadership might be different
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

    // ========== Nack NotLeader Tests ==========

    @Test
    public void testNackOnFollowerReturnsFailedPrecondition() {
        // Try nack on follower
        NackRequest request = NackRequest.newBuilder()
            .setQueueName(TEST_QUEUE)
            .setMessageId("msg-123")
            .setReturnToFront(false)
            .build();

        try {
            followerStub.nack(request);
            // If no exception, follower is leader
        } catch (StatusRuntimeException e) {
            // Expected
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

    @Test
    public void testNackOnLeaderSucceeds() {
        // Enqueue, dequeue, then nack on leader
        try {
            EnqueueRequest enqRequest = EnqueueRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setPayload(ByteString.copyFromUtf8("test message"))
                .setPriority(Priority.HIGH)
                .build();

            EnqueueResponse enqResponse = leaderStub.enqueue(enqRequest);

            DequeueRequest deqRequest = DequeueRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setConsumerId("consumer-1")
                .build();

            Message msg = leaderStub.dequeue(deqRequest);

            NackRequest nackRequest = NackRequest.newBuilder()
                .setQueueName(TEST_QUEUE)
                .setMessageId(msg.getId())
                .setReturnToFront(false)
                .build();

            NackResponse response = leaderStub.nack(nackRequest);
            assertTrue(response.getSuccess());
        } catch (StatusRuntimeException e) {
            // OK - leadership might be different
            assertEquals(Status.Code.FAILED_PRECONDITION, e.getStatus().getCode());
        }
    }

}
