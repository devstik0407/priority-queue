package com.keychain.queue;

import com.keychain.message.Message;
import com.keychain.message.Priority;

import java.util.*;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe priority queue implementation.
 *
 * Key design:
 * - Ready messages stored in priority heap (HIGH > MEDIUM > LOW, FIFO within priority)
 * - In-flight messages tracked in map for O(1) ack lookup
 * - Single ReadWriteLock per queue for concurrency control
 * - Background visibility timeout handled externally via reaper thread
 */
public class Queue {
    private final QueueConfig config;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    // Ready messages: priority heap ordered by (priority DESC, createdAt ASC)
    private final PriorityQueue<Message> readyMessages;

    // In-flight messages: id -> (message, dequeuedAt)
    private final Map<String, InFlightMessage> inFlightMessages = new HashMap<>();

    // Dead-letter queue for messages exceeding retry limit
    private final List<Message> deadLetterQueue = new ArrayList<>();

    // Metrics counters
    private long totalEnqueued = 0;
    private long totalAcknowledged = 0;
    private long totalDLQMoved = 0;

    public Queue(QueueConfig config) {
        this.config = config;
        // Comparator: priority DESC (HIGH=2 first), then createdAt ASC (FIFO)
        this.readyMessages = new PriorityQueue<>((m1, m2) -> {
            int priorityComparison = Integer.compare(m2.getPriority().getLevel(), m1.getPriority().getLevel());
            if (priorityComparison != 0) {
                return priorityComparison;
            }
            return Long.compare(m1.getCreatedAt(), m2.getCreatedAt());
        });
    }

    /**
     * Enqueue a message to the queue.
     * Returns the message ID.
     */
    public String enqueue(byte[] payload, Priority priority, Long ttlMs) {
        long now = System.currentTimeMillis();
        long ttl = ttlMs != null ? ttlMs : config.getDefaultTtlMs();
        long expiryTime = now + ttl;

        Message message = new Message(payload, priority, now, expiryTime);

        lock.writeLock().lock();
        try {
            readyMessages.offer(message);
            totalEnqueued++;
            return message.getId();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Dequeue the highest-priority available message.
     * Marks it as in-flight (invisible to other consumers).
     * Returns null if no message available.
     */
    public Message dequeue() {
        long now = System.currentTimeMillis();

        lock.writeLock().lock();
        try {
            // Skip expired messages
            while (!readyMessages.isEmpty()) {
                Message msg = readyMessages.peek();
                if (msg.isExpired(now)) {
                    readyMessages.poll();
                    continue;
                }
                break;
            }

            if (readyMessages.isEmpty()) {
                return null;
            }

            Message message = readyMessages.poll();
            message.setDequeuedAt(now);
            inFlightMessages.put(message.getId(), new InFlightMessage(message, now));
            return message;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Acknowledge a message by ID, removing it permanently.
     * Returns true if acknowledged, false if not found.
     */
    public boolean acknowledge(String messageId) {
        lock.writeLock().lock();
        try {
            if (inFlightMessages.remove(messageId) != null) {
                totalAcknowledged++;
                return true;
            }
            return false;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Handle visibility timeout expiry: move message back to ready queue.
     * Also handles retry limit: moves to DLQ if exceeded.
     * This is typically called by a background reaper thread.
     */
    public void processVisibilityTimeouts() {
        long now = System.currentTimeMillis();

        lock.writeLock().lock();
        try {
            List<String> expiredMessageIds = new ArrayList<>();

            for (Map.Entry<String, InFlightMessage> entry : inFlightMessages.entrySet()) {
                InFlightMessage inflight = entry.getValue();
                long timeSinceDequeuedMs = now - inflight.dequeuedAt;

                if (timeSinceDequeuedMs > config.getVisibilityTimeoutMs()) {
                    expiredMessageIds.add(entry.getKey());
                }
            }

            for (String messageId : expiredMessageIds) {
                InFlightMessage inflight = inFlightMessages.remove(messageId);
                Message message = inflight.message;
                message.incrementRetryCount();

                if (message.getRetryCount() > config.getRetryLimit()) {
                    deadLetterQueue.add(message);
                    totalDLQMoved++;
                } else {
                    readyMessages.offer(message);
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Get the number of ready messages by priority.
     */
    public Map<Priority, Integer> getReadyMessageCount() {
        lock.readLock().lock();
        try {
            Map<Priority, Integer> counts = new HashMap<>();
            counts.put(Priority.HIGH, 0);
            counts.put(Priority.MEDIUM, 0);
            counts.put(Priority.LOW, 0);

            for (Message msg : readyMessages) {
                counts.merge(msg.getPriority(), 1, Integer::sum);
            }

            return counts;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get total number of ready messages.
     */
    public int getTotalReadyMessages() {
        lock.readLock().lock();
        try {
            return readyMessages.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get number of in-flight messages.
     */
    public int getInFlightCount() {
        lock.readLock().lock();
        try {
            return inFlightMessages.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get the age of the oldest non-expired, non-in-flight message in seconds.
     * Returns -1 if no such message exists.
     */
    public long getOldestMessageAgeSeconds() {
        long now = System.currentTimeMillis();

        lock.readLock().lock();
        try {
            for (Message msg : readyMessages) {
                if (!msg.isExpired(now)) {
                    return (now - msg.getCreatedAt()) / 1000;
                }
            }
            return -1;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get dead-letter queue size.
     */
    public int getDLQSize() {
        lock.readLock().lock();
        try {
            return deadLetterQueue.size();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get list of messages in DLQ (read-only copy).
     */
    public List<Message> getDLQMessages() {
        lock.readLock().lock();
        try {
            return new ArrayList<>(deadLetterQueue);
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getTotalEnqueued() {
        lock.readLock().lock();
        try {
            return totalEnqueued;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getTotalAcknowledged() {
        lock.readLock().lock();
        try {
            return totalAcknowledged;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getTotalDLQMoved() {
        lock.readLock().lock();
        try {
            return totalDLQMoved;
        } finally {
            lock.readLock().unlock();
        }
    }

    public QueueConfig getConfig() {
        return config;
    }

    /**
     * Helper class to track in-flight messages with their dequeued timestamp.
     */
    private static class InFlightMessage {
        Message message;
        long dequeuedAt;

        InFlightMessage(Message message, long dequeuedAt) {
            this.message = message;
            this.dequeuedAt = dequeuedAt;
        }
    }
}
