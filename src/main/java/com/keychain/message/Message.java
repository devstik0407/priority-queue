package com.keychain.message;

import java.util.UUID;

/**
 * Represents a message in the queue.
 * Immutable design for thread safety.
 */
public class Message {
    private final String id;
    private final byte[] payload;
    private final Priority priority;
    private final long createdAt;
    private final long expiryTime;
    private volatile int retryCount;
    private volatile long dequeuedAt;

    public Message(byte[] payload, Priority priority, long createdAt, long expiryTime) {
        this.id = UUID.randomUUID().toString();
        this.payload = payload.clone();
        this.priority = priority;
        this.createdAt = createdAt;
        this.expiryTime = expiryTime;
        this.retryCount = 0;
        this.dequeuedAt = -1;
    }

    public String getId() {
        return id;
    }

    public byte[] getPayload() {
        return payload.clone();
    }

    public Priority getPriority() {
        return priority;
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public long getExpiryTime() {
        return expiryTime;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public synchronized void incrementRetryCount() {
        this.retryCount++;
    }

    public long getDequeuedAt() {
        return dequeuedAt;
    }

    public synchronized void setDequeuedAt(long dequeuedAt) {
        this.dequeuedAt = dequeuedAt;
    }

    public boolean isExpired(long now) {
        return now > expiryTime;
    }

    @Override
    public String toString() {
        return "Message{" +
                "id='" + id + '\'' +
                ", priority=" + priority +
                ", retryCount=" + retryCount +
                ", createdAt=" + createdAt +
                '}';
    }
}
