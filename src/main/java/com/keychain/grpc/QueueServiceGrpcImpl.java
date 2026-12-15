package com.keychain.grpc;

import com.keychain.grpc.api.*;
import com.keychain.message.Priority;
import com.keychain.queue.QueueConfig;
import com.keychain.queue.QueueService;
import com.keychain.queue.NotLeaderException;
import com.keychain.queue.DistributedQueueService;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.logging.Logger;

/**
 * gRPC implementation of the Keychain Queue Service.
 * Adapts the core QueueService to gRPC API.
 */
public class QueueServiceGrpcImpl extends QueueServiceGrpc.QueueServiceImplBase {
    private final QueueService queueService;

    public QueueServiceGrpcImpl(QueueService queueService) {
        this.queueService = queueService;
    }

    // ========================================================================
    // CreateQueue RPC
    // ========================================================================

    @Override
    public void createQueue(CreateQueueRequest request,
                           StreamObserver<CreateQueueResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();

            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name cannot be empty")
                        .asException());
                return;
            }

            QueueConfig config = QueueConfig.builder(queueName)
                    .visibilityTimeoutMs(
                        request.getVisibilityTimeoutMs() > 0
                            ? request.getVisibilityTimeoutMs()
                            : 30_000)
                    .retryLimit(
                        request.getRetryLimit() > 0
                            ? request.getRetryLimit()
                            : 3)
                    .defaultTtlMs(
                        request.getDefaultTtlMs() > 0
                            ? request.getDefaultTtlMs()
                            : 86_400_000)
                    .build();

            queueService.createQueue(config);

            responseObserver.onNext(CreateQueueResponse.newBuilder()
                    .setQueueName(queueName)
                    .setCreated(true)
                    .build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error creating queue: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // Enqueue RPC
    // ========================================================================

    @Override
    public void enqueue(EnqueueRequest request,
                       StreamObserver<EnqueueResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name required")
                        .asException());
                return;
            }

            if (request.getPayload().isEmpty()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Payload cannot be empty")
                        .asException());
                return;
            }

            Priority priority = protoPriorityToQueuePriority(request.getPriority());
            Long ttlMs = request.getTtlMs() > 0 ? request.getTtlMs() : null;

            String messageId = queueService.enqueue(
                    queueName,
                    request.getPayload().toByteArray(),
                    priority,
                    ttlMs);

            responseObserver.onNext(EnqueueResponse.newBuilder()
                    .setMessageId(messageId)
                    .setTimestamp(System.currentTimeMillis())
                    .build());
            responseObserver.onCompleted();
        } catch (NotLeaderException e) {
            // This node is not the leader for this queue
            String description = e.getMessage();
            if (e.hasLeaderInfo()) {
                description += String.format(" | Connect to %s:%d",
                    e.getLeaderHost(), e.getLeaderPort());
            }
            responseObserver.onError(
                Status.FAILED_PRECONDITION
                    .withDescription(description)
                    .asException());
        } catch (IllegalArgumentException e) {
            responseObserver.onError(
                Status.NOT_FOUND
                    .withDescription(e.getMessage())
                    .asException());
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error enqueuing message: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // Dequeue RPC
    // ========================================================================

    @Override
    public void dequeue(DequeueRequest request,
                       StreamObserver<Message> responseObserver) {
        try {
            String queueName = request.getQueueName();
            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name required")
                        .asException());
                return;
            }

            com.keychain.message.Message msg = queueService.dequeue(queueName);

            if (msg != null) {
                responseObserver.onNext(queueMessageToProtoMessage(msg, queueName));
            } else {
                // Return empty message for empty queue
                responseObserver.onNext(Message.newBuilder().build());
            }
            responseObserver.onCompleted();
        } catch (NotLeaderException e) {
            // This node is not the leader for this queue
            String description = e.getMessage();
            if (e.hasLeaderInfo()) {
                description += String.format(" | Connect to %s:%d",
                    e.getLeaderHost(), e.getLeaderPort());
            }
            responseObserver.onError(
                Status.FAILED_PRECONDITION
                    .withDescription(description)
                    .asException());
        } catch (IllegalArgumentException e) {
            responseObserver.onError(
                Status.NOT_FOUND
                    .withDescription(e.getMessage())
                    .asException());
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error dequeuing message: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // Acknowledge RPC
    // ========================================================================

    @Override
    public void acknowledge(AcknowledgeRequest request,
                           StreamObserver<AcknowledgeResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            String messageId = request.getMessageId();

            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name required")
                        .asException());
                return;
            }

            if (messageId == null || messageId.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Message ID required")
                        .asException());
                return;
            }

            boolean success = queueService.acknowledge(queueName, messageId);

            responseObserver.onNext(AcknowledgeResponse.newBuilder()
                    .setSuccess(success)
                    .setError(success ? "" : "Message not found")
                    .build());
            responseObserver.onCompleted();
        } catch (NotLeaderException e) {
            // This node is not the leader for this queue
            String description = e.getMessage();
            if (e.hasLeaderInfo()) {
                description += String.format(" | Connect to %s:%d",
                    e.getLeaderHost(), e.getLeaderPort());
            }
            responseObserver.onError(
                Status.FAILED_PRECONDITION
                    .withDescription(description)
                    .asException());
        } catch (IllegalArgumentException e) {
            responseObserver.onError(
                Status.NOT_FOUND
                    .withDescription(e.getMessage())
                    .asException());
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error acknowledging message: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // Nack RPC
    // ========================================================================

    @Override
    public void nack(NackRequest request,
                    StreamObserver<NackResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            String messageId = request.getMessageId();

            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name required")
                        .asException());
                return;
            }

            if (messageId == null || messageId.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Message ID required")
                        .asException());
                return;
            }

            // Nack by not acknowledging - message will timeout and be retried
            // For now, just return success (actual implementation would track consumer intent)
            responseObserver.onNext(NackResponse.newBuilder()
                    .setSuccess(true)
                    .build());
            responseObserver.onCompleted();
        } catch (NotLeaderException e) {
            // This node is not the leader for this queue
            String description = e.getMessage();
            if (e.hasLeaderInfo()) {
                description += String.format(" | Connect to %s:%d",
                    e.getLeaderHost(), e.getLeaderPort());
            }
            responseObserver.onError(
                Status.FAILED_PRECONDITION
                    .withDescription(description)
                    .asException());
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error nacking message: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // GetMetrics RPC
    // ========================================================================

    @Override
    public void getMetrics(MetricsRequest request,
                          StreamObserver<QueueMetricsResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name required")
                        .asException());
                return;
            }

            com.keychain.queue.QueueMetrics metrics = queueService.getQueueMetrics(queueName);

            responseObserver.onNext(QueueMetricsResponse.newBuilder()
                    .setQueueName(metrics.getQueueName())
                    .setTotalEnqueued(metrics.getTotalEnqueued())
                    .setTotalAcknowledged(metrics.getTotalAcknowledged())
                    .setTotalDlqMoved(metrics.getTotalDLQMoved())
                    .setReadyHigh(metrics.getReadyHigh())
                    .setReadyMedium(metrics.getReadyMedium())
                    .setReadyLow(metrics.getReadyLow())
                    .setInFlight(metrics.getInFlightCount())
                    .setOldestMessageAgeSeconds(metrics.getOldestMessageAgeSeconds())
                    .setDlqSize(metrics.getDlqSize())
                    .setTimestamp(System.currentTimeMillis())
                    .build());
            responseObserver.onCompleted();
        } catch (IllegalArgumentException e) {
            responseObserver.onError(
                Status.NOT_FOUND
                    .withDescription(e.getMessage())
                    .asException());
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error getting metrics: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // ListQueues RPC
    // ========================================================================

    @Override
    public void listQueues(Empty request,
                          StreamObserver<ListQueuesResponse> responseObserver) {
        try {
            var queueNames = queueService.getQueueNames();

            ListQueuesResponse.Builder builder = ListQueuesResponse.newBuilder();
            for (String name : queueNames) {
                builder.addQueueNames(name);
            }
            builder.setTotalQueues(queueNames.size());

            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error listing queues: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // GetAllMetrics RPC
    // ========================================================================

    @Override
    public void getAllMetrics(Empty request,
                             StreamObserver<AllMetricsResponse> responseObserver) {
        try {
            var allMetrics = queueService.getAllMetrics();

            AllMetricsResponse.Builder builder = AllMetricsResponse.newBuilder();
            for (var metrics : allMetrics.values()) {
                builder.addQueueMetrics(QueueMetricsResponse.newBuilder()
                        .setQueueName(metrics.getQueueName())
                        .setTotalEnqueued(metrics.getTotalEnqueued())
                        .setTotalAcknowledged(metrics.getTotalAcknowledged())
                        .setTotalDlqMoved(metrics.getTotalDLQMoved())
                        .setReadyHigh(metrics.getReadyHigh())
                        .setReadyMedium(metrics.getReadyMedium())
                        .setReadyLow(metrics.getReadyLow())
                        .setInFlight(metrics.getInFlightCount())
                        .setOldestMessageAgeSeconds(metrics.getOldestMessageAgeSeconds())
                        .setDlqSize(metrics.getDlqSize())
                        .setTimestamp(System.currentTimeMillis())
                        .build());
            }
            builder.setTimestamp(System.currentTimeMillis());

            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error getting all metrics: " + e.getMessage())
                    .asException());
        }
    }

    // ========================================================================
    // BulkEnqueue RPC (Streaming)
    // ========================================================================

    @Override
    public StreamObserver<EnqueueRequest> bulkEnqueue(
            StreamObserver<EnqueueResponse> responseObserver) {
        return new StreamObserver<EnqueueRequest>() {
            @Override
            public void onNext(EnqueueRequest request) {
                try {
                    if (request.getQueueName().isBlank() || request.getPayload().isEmpty()) {
                        throw new IllegalArgumentException("Invalid enqueue request");
                    }

                    Priority priority = protoPriorityToQueuePriority(request.getPriority());
                    Long ttlMs = request.getTtlMs() > 0 ? request.getTtlMs() : null;

                    String messageId = queueService.enqueue(
                            request.getQueueName(),
                            request.getPayload().toByteArray(),
                            priority,
                            ttlMs);

                    responseObserver.onNext(EnqueueResponse.newBuilder()
                            .setMessageId(messageId)
                            .setTimestamp(System.currentTimeMillis())
                            .build());
                } catch (Exception e) {
                    responseObserver.onError(
                        Status.INTERNAL
                            .withDescription("Error in bulk enqueue: " + e.getMessage())
                            .asException());
                }
            }

            @Override
            public void onError(Throwable t) {
                responseObserver.onError(t);
            }

            @Override
            public void onCompleted() {
                responseObserver.onCompleted();
            }
        };
    }

    // ========================================================================
    // SubscribeToQueue RPC (Bidirectional Streaming)
    // ========================================================================

    @Override
    public StreamObserver<SubscribeRequest> subscribeToQueue(
            StreamObserver<Message> responseObserver) {
        return new StreamObserver<SubscribeRequest>() {
            private volatile boolean subscribed = false;
            private volatile String queueName = null;

            @Override
            public void onNext(SubscribeRequest request) {
                try {
                    queueName = request.getQueueName();
                    if (queueName == null || queueName.isBlank()) {
                        throw new IllegalArgumentException("Queue name required");
                    }

                    subscribed = true;

                    // Start polling for messages in background thread
                    new Thread(() -> pollMessages(queueName, responseObserver)).start();
                } catch (Exception e) {
                    responseObserver.onError(
                        Status.INVALID_ARGUMENT
                            .withDescription(e.getMessage())
                            .asException());
                }
            }

            @Override
            public void onError(Throwable t) {
                subscribed = false;
                responseObserver.onError(t);
            }

            @Override
            public void onCompleted() {
                subscribed = false;
                responseObserver.onCompleted();
            }

            private void pollMessages(String queueName, StreamObserver<Message> observer) {
                while (subscribed) {
                    try {
                        com.keychain.message.Message msg = queueService.dequeue(queueName);
                        if (msg != null) {
                            observer.onNext(queueMessageToProtoMessage(msg, queueName));
                        } else {
                            Thread.sleep(100); // Back off if queue is empty
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    } catch (Exception e) {
                        observer.onError(e);
                        break;
                    }
                }
            }
        };
    }

    // ========================================================================
    // Helper Methods
    // ========================================================================

    private Priority protoPriorityToQueuePriority(com.keychain.grpc.api.Priority protoPriority) {
        return switch (protoPriority) {
            case HIGH -> Priority.HIGH;
            case MEDIUM -> Priority.MEDIUM;
            case LOW -> Priority.LOW;
            default -> Priority.MEDIUM;
        };
    }

    private com.keychain.grpc.api.Priority queuePriorityToProtoPriority(Priority priority) {
        return switch (priority) {
            case HIGH -> com.keychain.grpc.api.Priority.HIGH;
            case MEDIUM -> com.keychain.grpc.api.Priority.MEDIUM;
            case LOW -> com.keychain.grpc.api.Priority.LOW;
        };
    }

    private Message queueMessageToProtoMessage(com.keychain.message.Message msg, String queueName) {
        return Message.newBuilder()
                .setId(msg.getId())
                .setPayload(com.google.protobuf.ByteString.copyFrom(msg.getPayload()))
                .setPriority(queuePriorityToProtoPriority(msg.getPriority()))
                .setCreatedAt(msg.getCreatedAt())
                .setRetryCount(msg.getRetryCount())
                .setQueueName(queueName)
                .build();
    }

    // ========================================================================
    // GetQueueMetadata RPC (for distributed mode)
    // ========================================================================

    @Override
    public void getQueueMetadata(QueueMetadataRequest request,
                                StreamObserver<QueueMetadata> responseObserver) {
        try {
            String queueName = request.getQueueName();
            if (queueName == null || queueName.isBlank()) {
                responseObserver.onError(
                    Status.INVALID_ARGUMENT
                        .withDescription("Queue name required")
                        .asException());
                return;
            }

            // Check if queue service is a DistributedQueueService
            if (!(queueService instanceof DistributedQueueService)) {
                // Single-node mode: this node is both leader and only replica
                responseObserver.onError(
                    Status.FAILED_PRECONDITION
                        .withDescription("Node is not in distributed mode")
                        .asException());
                return;
            }

            DistributedQueueService distributedService = (DistributedQueueService) queueService;
            DistributedQueueService.QueueMetadataInfo metadata =
                distributedService.getQueueMetadata(queueName);

            // Build leader node info
            com.keychain.grpc.api.NodeInfo leaderProto = null;
            if (metadata.leader != null) {
                leaderProto = com.keychain.grpc.api.NodeInfo.newBuilder()
                    .setNodeId(metadata.leader.getNodeId())
                    .setHost(metadata.leader.getHost())
                    .setPort(metadata.leader.getPort())
                    .setRegion(metadata.leader.getRegion())
                    .build();
            }

            // Build follower node infos
            java.util.List<com.keychain.grpc.api.NodeInfo> followersProto =
                new java.util.ArrayList<>();
            for (com.keychain.cluster.NodeInfo follower : metadata.followers) {
                followersProto.add(com.keychain.grpc.api.NodeInfo.newBuilder()
                    .setNodeId(follower.getNodeId())
                    .setHost(follower.getHost())
                    .setPort(follower.getPort())
                    .setRegion(follower.getRegion())
                    .build());
            }

            // Build response
            QueueMetadata response = QueueMetadata.newBuilder()
                .setQueueName(metadata.queueName)
                .setLeader(leaderProto != null ? leaderProto :
                    com.keychain.grpc.api.NodeInfo.newBuilder().build())
                .addAllFollowers(followersProto)
                .setIsDistributed(metadata.isDistributed)
                .setClusterName(metadata.clusterName != null ? metadata.clusterName : "")
                .setReplicationFactor(metadata.replicationFactor)
                .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                Status.INTERNAL
                    .withDescription("Error getting queue metadata: " + e.getMessage())
                    .asException());
        }
    }
}
