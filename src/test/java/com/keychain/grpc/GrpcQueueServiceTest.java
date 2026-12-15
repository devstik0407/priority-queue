package com.keychain.grpc;

import com.keychain.grpc.api.*;
import com.keychain.queue.QueueConfig;
import com.keychain.queue.QueueService;
import com.google.protobuf.ByteString;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.testing.GrpcCleanupRule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests for gRPC Queue Service implementation.
 * Uses in-process gRPC testing framework.
 */
public class GrpcQueueServiceTest {
    public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();
    private QueueService queueService;
    private QueueServiceGrpc.QueueServiceBlockingStub blockingStub;

    @BeforeEach
    public void setUp() throws Exception {
        queueService = new QueueService();
        queueService.createQueue(QueueConfig.builder("test-queue").build());

        String serverName = InProcessServerBuilder.generateName();
        grpcCleanup.register(InProcessServerBuilder
                .forName(serverName)
                .directExecutor()
                .addService(new QueueServiceGrpcImpl(queueService))
                .build()
                .start());

        blockingStub = QueueServiceGrpc.newBlockingStub(
                grpcCleanup.register(InProcessChannelBuilder.forName(serverName)
                        .directExecutor()
                        .build()));
    }

    @Test
    public void testEnqueue() {
        EnqueueRequest request = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("test message"))
                .setPriority(Priority.HIGH)
                .setTtlMs(60_000)
                .build();

        EnqueueResponse response = blockingStub.enqueue(request);

        assertThat(response.getMessageId()).isNotEmpty();
        assertThat(response.getTimestamp()).isGreaterThan(0);
    }

    @Test
    public void testEnqueueInvalidQueueName() {
        EnqueueRequest request = EnqueueRequest.newBuilder()
                .setQueueName("")
                .setPayload(ByteString.copyFromUtf8("test"))
                .setPriority(Priority.HIGH)
                .build();

        assertThatThrownBy(() -> blockingStub.enqueue(request))
                .hasMessageContaining("Queue name required");
    }

    @Test
    public void testDequeue() {
        // Enqueue a message first
        EnqueueRequest enqReq = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("test message"))
                .setPriority(Priority.HIGH)
                .build();

        EnqueueResponse enqResp = blockingStub.enqueue(enqReq);

        // Dequeue it
        DequeueRequest deqReq = DequeueRequest.newBuilder()
                .setQueueName("test-queue")
                .setConsumerId("consumer-1")
                .build();

        Message msg = blockingStub.dequeue(deqReq);

        assertThat(msg).isNotNull();
        assertThat(msg.getId()).isEqualTo(enqResp.getMessageId());
        assertThat(msg.getPayload().toStringUtf8()).isEqualTo("test message");
        assertThat(msg.getPriority()).isEqualTo(Priority.HIGH);
    }

    @Test
    public void testAcknowledge() {
        // Enqueue and dequeue
        EnqueueRequest enqReq = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("test"))
                .setPriority(Priority.MEDIUM)
                .build();

        EnqueueResponse enqResp = blockingStub.enqueue(enqReq);

        DequeueRequest deqReq = DequeueRequest.newBuilder()
                .setQueueName("test-queue")
                .build();

        Message msg = blockingStub.dequeue(deqReq);

        // Acknowledge
        AcknowledgeRequest ackReq = AcknowledgeRequest.newBuilder()
                .setQueueName("test-queue")
                .setMessageId(msg.getId())
                .build();

        AcknowledgeResponse ackResp = blockingStub.acknowledge(ackReq);

        assertThat(ackResp.getSuccess()).isTrue();
    }

    @Test
    public void testAcknowledgeNonExistent() {
        AcknowledgeRequest request = AcknowledgeRequest.newBuilder()
                .setQueueName("test-queue")
                .setMessageId("non-existent-id")
                .build();

        AcknowledgeResponse response = blockingStub.acknowledge(request);

        assertThat(response.getSuccess()).isFalse();
    }

    @Test
    public void testGetMetrics() {
        // Enqueue some messages
        for (int i = 0; i < 3; i++) {
            EnqueueRequest request = EnqueueRequest.newBuilder()
                    .setQueueName("test-queue")
                    .setPayload(ByteString.copyFromUtf8("msg-" + i))
                    .setPriority(Priority.HIGH)
                    .build();

            blockingStub.enqueue(request);
        }

        // Get metrics
        MetricsRequest request = MetricsRequest.newBuilder()
                .setQueueName("test-queue")
                .build();

        QueueMetricsResponse metrics = blockingStub.getMetrics(request);

        assertThat(metrics.getQueueName()).isEqualTo("test-queue");
        assertThat(metrics.getTotalEnqueued()).isEqualTo(3);
        assertThat(metrics.getReadyHigh()).isEqualTo(3);
    }

    @Test
    public void testPriorityOrdering() {
        // Enqueue with different priorities
        EnqueueRequest lowReq = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("low"))
                .setPriority(Priority.LOW)
                .build();

        EnqueueRequest highReq = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("high"))
                .setPriority(Priority.HIGH)
                .build();

        EnqueueRequest mediumReq = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("medium"))
                .setPriority(Priority.MEDIUM)
                .build();

        blockingStub.enqueue(lowReq);
        blockingStub.enqueue(highReq);
        blockingStub.enqueue(mediumReq);

        // Dequeue should return in priority order
        DequeueRequest deqReq = DequeueRequest.newBuilder()
                .setQueueName("test-queue")
                .build();

        Message msg1 = blockingStub.dequeue(deqReq);
        Message msg2 = blockingStub.dequeue(deqReq);
        Message msg3 = blockingStub.dequeue(deqReq);

        assertThat(msg1.getPayload().toStringUtf8()).isEqualTo("high");
        assertThat(msg2.getPayload().toStringUtf8()).isEqualTo("medium");
        assertThat(msg3.getPayload().toStringUtf8()).isEqualTo("low");
    }

    @Test
    public void testListQueues() {
        queueService.createQueue(QueueConfig.builder("queue-1").build());
        queueService.createQueue(QueueConfig.builder("queue-2").build());

        ListQueuesResponse response = blockingStub.listQueues(Empty.newBuilder().build());

        assertThat(response.getQueueNamesList()).contains("test-queue", "queue-1", "queue-2");
        assertThat(response.getTotalQueues()).isGreaterThanOrEqualTo(3);
    }

    @Test
    public void testGetAllMetrics() {
        queueService.createQueue(QueueConfig.builder("queue-2").build());

        // Add messages to both queues
        EnqueueRequest req1 = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.copyFromUtf8("msg1"))
                .setPriority(Priority.HIGH)
                .build();

        EnqueueRequest req2 = EnqueueRequest.newBuilder()
                .setQueueName("queue-2")
                .setPayload(ByteString.copyFromUtf8("msg2"))
                .setPriority(Priority.LOW)
                .build();

        blockingStub.enqueue(req1);
        blockingStub.enqueue(req2);

        AllMetricsResponse response = blockingStub.getAllMetrics(Empty.newBuilder().build());

        assertThat(response.getQueueMetricsList()).hasSize(2);
        boolean foundQueue1 = false;
        boolean foundQueue2 = false;

        for (QueueMetricsResponse m : response.getQueueMetricsList()) {
            if (m.getQueueName().equals("test-queue")) {
                foundQueue1 = true;
                assertThat(m.getTotalEnqueued()).isEqualTo(1);
            }
            if (m.getQueueName().equals("queue-2")) {
                foundQueue2 = true;
                assertThat(m.getTotalEnqueued()).isEqualTo(1);
            }
        }

        assertThat(foundQueue1 && foundQueue2).isTrue();
    }

    @Test
    public void testCreateQueue() {
        CreateQueueRequest request = CreateQueueRequest.newBuilder()
                .setQueueName("new-queue")
                .setVisibilityTimeoutMs(60_000)
                .setRetryLimit(5)
                .build();

        CreateQueueResponse response = blockingStub.createQueue(request);

        assertThat(response.getQueueName()).isEqualTo("new-queue");
        assertThat(response.getCreated()).isTrue();
    }

    @Test
    public void testEmptyPayloadError() {
        EnqueueRequest request = EnqueueRequest.newBuilder()
                .setQueueName("test-queue")
                .setPayload(ByteString.EMPTY)
                .setPriority(Priority.HIGH)
                .build();

        assertThatThrownBy(() -> blockingStub.enqueue(request))
                .hasMessageContaining("Payload cannot be empty");
    }

    @Test
    public void testDequeueEmptyQueue() {
        DequeueRequest request = DequeueRequest.newBuilder()
                .setQueueName("test-queue")
                .build();

        Message response = blockingStub.dequeue(request);

        // Should return empty message, not error
        assertThat(response).isNotNull();
    }
}
