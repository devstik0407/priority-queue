package com.keychain.queue;

/**
 * Thrown when a queue operation is attempted on a non-leader node.
 *
 * In distributed mode, queue operations (enqueue, dequeue, ack, nack) are only
 * allowed on the leader node for that queue. Followers and non-primary nodes
 * should reject requests and direct clients to the leader.
 */
public class NotLeaderException extends RuntimeException {
    private final String queueName;
    private final String currentNodeId;
    private final String leaderNodeId;
    private final String leaderHost;
    private final int leaderPort;

    /**
     * Create a NotLeaderException with leader information.
     */
    public NotLeaderException(String queueName, String currentNodeId,
                            String leaderNodeId, String leaderHost, int leaderPort) {
        super(String.format(
            "Node '%s' is not leader for queue '%s'. Leader is '%s' at %s:%d",
            currentNodeId, queueName, leaderNodeId, leaderHost, leaderPort
        ));
        this.queueName = queueName;
        this.currentNodeId = currentNodeId;
        this.leaderNodeId = leaderNodeId;
        this.leaderHost = leaderHost;
        this.leaderPort = leaderPort;
    }

    /**
     * Create a NotLeaderException without full details.
     */
    public NotLeaderException(String queueName, String currentNodeId) {
        super(String.format(
            "Node '%s' is not leader for queue '%s'. Check cluster status.",
            currentNodeId, queueName
        ));
        this.queueName = queueName;
        this.currentNodeId = currentNodeId;
        this.leaderNodeId = null;
        this.leaderHost = null;
        this.leaderPort = 0;
    }

    // Getters for client error handling
    public String getQueueName() {
        return queueName;
    }

    public String getCurrentNodeId() {
        return currentNodeId;
    }

    public String getLeaderNodeId() {
        return leaderNodeId;
    }

    public String getLeaderHost() {
        return leaderHost;
    }

    public int getLeaderPort() {
        return leaderPort;
    }

    public boolean hasLeaderInfo() {
        return leaderNodeId != null && leaderHost != null;
    }
}
