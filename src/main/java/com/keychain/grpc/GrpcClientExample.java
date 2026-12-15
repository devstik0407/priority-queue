package com.keychain.grpc;

import com.keychain.grpc.api.*;
import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import com.google.protobuf.ByteString;
import java.util.concurrent.TimeUnit;

/**
 * Example gRPC client for Keychain Queue Service.
 * Demonstrates how to use the gRPC API for enqueueing, dequeueing, and acknowledging messages.
 */
public class GrpcClientExample {
    private final ManagedChannel channel;
    private final QueueServiceGrpc.QueueServiceBlockingStub blockingStub;

    public GrpcClientExample(String host, int port) {
        channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        blockingStub = QueueServiceGrpc.newBlockingStub(channel);
    }

    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    // ========================================================================
    // Example Operations
    // ========================================================================

    public void exampleCreateQueue() {
        System.out.println("\n=== Create Queue ===");
        CreateQueueRequest request = CreateQueueRequest.newBuilder()
                .setQueueName("example-queue")
                .setVisibilityTimeoutMs(30_000)
                .setRetryLimit(3)
                .build();

        CreateQueueResponse response = blockingStub.createQueue(request);
        System.out.println("Created queue: " + response.getQueueName());
    }

    public void exampleEnqueue() {
        System.out.println("\n=== Enqueue Messages ===");

        String[] messages = {
            "HIGH priority task",
            "MEDIUM priority task",
            "LOW priority task"
        };

        Priority[] priorities = {Priority.HIGH, Priority.MEDIUM, Priority.LOW};

        for (int i = 0; i < messages.length; i++) {
            EnqueueRequest request = EnqueueRequest.newBuilder()
                    .setQueueName("orders")
                    .setPayload(ByteString.copyFromUtf8(messages[i]))
                    .setPriority(priorities[i])
                    .setTtlMs(60_000)  // 1 minute TTL
                    .build();

            EnqueueResponse response = blockingStub.enqueue(request);
            System.out.println("Enqueued message ID: " + response.getMessageId() +
                    " (priority: " + priorities[i] + ")");
        }
    }

    public void exampleDequeueAndAck() {
        System.out.println("\n=== Dequeue and Acknowledge ===");

        for (int i = 0; i < 2; i++) {
            // Dequeue
            DequeueRequest dequeueReq = DequeueRequest.newBuilder()
                    .setQueueName("orders")
                    .setConsumerId("consumer-1")
                    .build();

            Message msg = blockingStub.dequeue(dequeueReq);

            if (msg != null && !msg.getId().isEmpty()) {
                System.out.println("Dequeued message: " + msg.getId() +
                        " (priority: " + msg.getPriority() + ", retries: " + msg.getRetryCount() + ")");
                System.out.println("  Payload: " + msg.getPayload().toStringUtf8());

                // Acknowledge
                AcknowledgeRequest ackReq = AcknowledgeRequest.newBuilder()
                        .setQueueName("orders")
                        .setMessageId(msg.getId())
                        .build();

                AcknowledgeResponse ackResp = blockingStub.acknowledge(ackReq);
                System.out.println("  Acknowledged: " + ackResp.getSuccess());
            } else {
                System.out.println("Queue is empty");
            }
        }
    }

    public void exampleGetMetrics() {
        System.out.println("\n=== Queue Metrics ===");

        MetricsRequest request = MetricsRequest.newBuilder()
                .setQueueName("orders")
                .build();

        QueueMetricsResponse metrics = blockingStub.getMetrics(request);

        System.out.println("Queue: " + metrics.getQueueName());
        System.out.println("  Total enqueued: " + metrics.getTotalEnqueued());
        System.out.println("  Total acknowledged: " + metrics.getTotalAcknowledged());
        System.out.println("  Total DLQ moved: " + metrics.getTotalDlqMoved());
        System.out.println("  Ready messages (H/M/L): " +
                metrics.getReadyHigh() + "/" +
                metrics.getReadyMedium() + "/" +
                metrics.getReadyLow());
        System.out.println("  In-flight: " + metrics.getInFlight());
        System.out.println("  Oldest message age: " + metrics.getOldestMessageAgeSeconds() + "s");
        System.out.println("  DLQ size: " + metrics.getDlqSize());
    }

    public void exampleListQueues() {
        System.out.println("\n=== List Queues ===");

        Empty request = Empty.newBuilder().build();
        ListQueuesResponse response = blockingStub.listQueues(request);

        System.out.println("Total queues: " + response.getTotalQueues());
        for (String queueName : response.getQueueNamesList()) {
            System.out.println("  - " + queueName);
        }
    }

    public void exampleGetAllMetrics() {
        System.out.println("\n=== All Queue Metrics ===");

        Empty request = Empty.newBuilder().build();
        AllMetricsResponse response = blockingStub.getAllMetrics(request);

        System.out.println("Metrics for " + response.getQueueMetricsList().size() + " queues:");
        for (QueueMetricsResponse metrics : response.getQueueMetricsList()) {
            System.out.println("\n  Queue: " + metrics.getQueueName());
            System.out.println("    Enqueued: " + metrics.getTotalEnqueued());
            System.out.println("    Ready: " + (metrics.getReadyHigh() + metrics.getReadyMedium() + metrics.getReadyLow()));
            System.out.println("    In-flight: " + metrics.getInFlight());
        }
    }

    // ========================================================================
    // Main
    // ========================================================================

    public static void main(String[] args) {
        String host = "localhost";
        int port = 50051;

        if (args.length > 0) {
            host = args[0];
        }
        if (args.length > 1) {
            try {
                port = Integer.parseInt(args[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port: " + args[1]);
                System.exit(1);
            }
        }

        GrpcClientExample client = new GrpcClientExample(host, port);

        try {
            System.out.println("Connected to gRPC server at " + host + ":" + port);

            // Run examples
            client.exampleListQueues();
            client.exampleEnqueue();
            client.exampleDequeueAndAck();
            client.exampleGetMetrics();
            client.exampleGetAllMetrics();

            System.out.println("\n=== Examples completed ===");
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            try {
                client.shutdown();
            } catch (InterruptedException e) {
                System.err.println("Shutdown interrupted: " + e.getMessage());
            }
        }
    }
}
