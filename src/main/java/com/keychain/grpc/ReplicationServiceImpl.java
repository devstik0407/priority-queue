package com.keychain.grpc;

import com.keychain.grpc.api.*;
import com.keychain.queue.QueueService;
import com.keychain.message.Priority;
import io.grpc.stub.StreamObserver;
import java.util.logging.Logger;
import java.util.logging.Level;

/**
 * gRPC service implementation for queue message replication.
 * Handles ReplicateMessage, ReplicateAck, ReplicateNack RPCs from leader nodes.
 */
public class ReplicationServiceImpl extends QueueReplicationGrpc.QueueReplicationImplBase {
    private static final Logger logger = Logger.getLogger(ReplicationServiceImpl.class.getName());

    private final QueueService queueService;
    private final String localNodeId;

    public ReplicationServiceImpl(QueueService queueService, String localNodeId) {
        this.queueService = queueService;
        this.localNodeId = localNodeId;
    }

    /**
     * Handle ReplicateMessage RPC from leader.
     */
    @Override
    public void replicateMessage(ReplicateMessageRequest request, StreamObserver<ReplicationResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            String messageId = request.getMessageId();
            byte[] payload = request.getPayload().toByteArray();
            int priorityCode = request.getPriority();
            long createdAt = request.getCreatedAt();
            long ttlMs = request.getTtlMs();
            String sourceNodeId = request.getSourceNodeId();

            logger.fine("Received ReplicateMessage for queue " + queueName + ", message " + messageId +
                    " from node " + sourceNodeId);

            // Convert priority code to Priority enum
            Priority priority = Priority.values()[Math.min(priorityCode, Priority.values().length - 1)];

            // Enqueue the replicated message
            queueService.enqueue(queueName, payload, priority, ttlMs);

            logger.fine("Successfully replicated message " + messageId + " to queue " + queueName);

            // Send success response
            ReplicationResponse response = ReplicationResponse.newBuilder()
                    .setSuccess(true)
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error handling ReplicateMessage", e);

            // Send error response
            ReplicationResponse response = ReplicationResponse.newBuilder()
                    .setSuccess(false)
                    .setError(e.getMessage())
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }

    /**
     * Handle ReplicateAck RPC from leader.
     */
    @Override
    public void replicateAck(ReplicateAckRequest request, StreamObserver<ReplicationResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            String messageId = request.getMessageId();
            String consumerId = request.getConsumerId();
            String sourceNodeId = request.getSourceNodeId();

            logger.fine("Received ReplicateAck for message " + messageId + " in queue " + queueName +
                    " from node " + sourceNodeId);

            // Acknowledge the message
            boolean success = queueService.acknowledge(queueName, messageId);

            logger.fine("Successfully replicated ack for message " + messageId);

            // Send response
            ReplicationResponse response = ReplicationResponse.newBuilder()
                    .setSuccess(success)
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error handling ReplicateAck", e);

            // Send error response
            ReplicationResponse response = ReplicationResponse.newBuilder()
                    .setSuccess(false)
                    .setError(e.getMessage())
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }

    /**
     * Handle ReplicateNack RPC from leader.
     * Note: Nack is not yet supported in QueueService, so we return success but don't apply it.
     */
    @Override
    public void replicateNack(ReplicateNackRequest request, StreamObserver<ReplicationResponse> responseObserver) {
        try {
            String queueName = request.getQueueName();
            String messageId = request.getMessageId();
            String consumerId = request.getConsumerId();
            boolean returnToFront = request.getReturnToFront();
            String sourceNodeId = request.getSourceNodeId();

            logger.fine("Received ReplicateNack for message " + messageId + " in queue " + queueName +
                    " from node " + sourceNodeId + ", returnToFront=" + returnToFront);

            // TODO: Implement nack operation when it's added to QueueService
            // For now, just log and return success
            logger.warning("Nack replication not yet implemented");

            // Send success response
            ReplicationResponse response = ReplicationResponse.newBuilder()
                    .setSuccess(true)
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error handling ReplicateNack", e);

            // Send error response
            ReplicationResponse response = ReplicationResponse.newBuilder()
                    .setSuccess(false)
                    .setError(e.getMessage())
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }

    /**
     * Handle HealthCheck RPC.
     */
    @Override
    public void healthCheck(HealthCheckRequest request, StreamObserver<HealthCheckResponse> responseObserver) {
        try {
            HealthCheckResponse response = HealthCheckResponse.newBuilder()
                    .setNodeId(localNodeId)
                    .setHealthy(true)
                    .setMessage("Node " + localNodeId + " is healthy")
                    .setTimestamp(System.currentTimeMillis())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            logger.log(Level.WARNING, "Error handling HealthCheck", e);
            responseObserver.onError(e);
        }
    }
}
