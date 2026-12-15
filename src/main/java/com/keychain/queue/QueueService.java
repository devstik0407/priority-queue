package com.keychain.queue;

import com.keychain.message.Message;
import com.keychain.message.Priority;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Central service managing all queues.
 *
 * Key design:
 * - ConcurrentHashMap for queue registry (lock-free reads for queue lookup)
 * - Per-queue locks handled inside Queue class
 * - Background reaper thread for visibility timeout processing
 * - Thread-safe queue creation
 */
public class QueueService {
    private final ConcurrentHashMap<String, Queue> queues = new ConcurrentHashMap<>();
    private volatile boolean running = true;
    private Thread reaperThread;
    private static final long REAPER_INTERVAL_MS = 1000;

    public QueueService() {
        startReaper();
    }

    /**
     * Create a named queue with configuration.
     * Idempotent: returns existing queue if already created.
     */
    public Queue createQueue(QueueConfig config) {
        return queues.computeIfAbsent(config.getName(), name -> new Queue(config));
    }

    /**
     * Get a queue by name. Returns null if not found.
     */
    public Queue getQueue(String name) {
        return queues.get(name);
    }

    /**
     * Enqueue a message to a named queue.
     * @throws IllegalArgumentException if queue doesn't exist.
     */
    public String enqueue(String queueName, byte[] payload, Priority priority, Long ttlMs) {
        Queue queue = getQueue(queueName);
        if (queue == null) {
            throw new IllegalArgumentException("Queue not found: " + queueName);
        }
        return queue.enqueue(payload, priority, ttlMs);
    }

    /**
     * Dequeue from a named queue.
     * @throws IllegalArgumentException if queue doesn't exist.
     */
    public Message dequeue(String queueName) {
        Queue queue = getQueue(queueName);
        if (queue == null) {
            throw new IllegalArgumentException("Queue not found: " + queueName);
        }
        return queue.dequeue();
    }

    /**
     * Acknowledge a message.
     * @throws IllegalArgumentException if queue doesn't exist.
     */
    public boolean acknowledge(String queueName, String messageId) {
        Queue queue = getQueue(queueName);
        if (queue == null) {
            throw new IllegalArgumentException("Queue not found: " + queueName);
        }
        return queue.acknowledge(messageId);
    }

    /**
     * Get metrics for a specific queue.
     * @throws IllegalArgumentException if queue doesn't exist.
     */
    public QueueMetrics getQueueMetrics(String queueName) {
        Queue queue = getQueue(queueName);
        if (queue == null) {
            throw new IllegalArgumentException("Queue not found: " + queueName);
        }

        Map<Priority, Integer> readyByPriority = queue.getReadyMessageCount();
        return new QueueMetrics(
                queueName,
                queue.getTotalEnqueued(),
                queue.getTotalAcknowledged(),
                queue.getTotalDLQMoved(),
                readyByPriority.getOrDefault(Priority.HIGH, 0),
                readyByPriority.getOrDefault(Priority.MEDIUM, 0),
                readyByPriority.getOrDefault(Priority.LOW, 0),
                queue.getInFlightCount(),
                queue.getOldestMessageAgeSeconds(),
                queue.getDLQSize()
        );
    }

    /**
     * Get metrics for all queues.
     */
    public Map<String, QueueMetrics> getAllMetrics() {
        Map<String, QueueMetrics> metrics = new HashMap<>();
        for (Queue queue : queues.values()) {
            metrics.put(queue.getConfig().getName(), getQueueMetrics(queue.getConfig().getName()));
        }
        return metrics;
    }

    /**
     * Start background reaper thread for processing visibility timeouts.
     * Runs periodically to check for expired in-flight messages.
     */
    private void startReaper() {
        reaperThread = new Thread(() -> {
            while (running) {
                try {
                    Thread.sleep(REAPER_INTERVAL_MS);
                    for (Queue queue : queues.values()) {
                        queue.processVisibilityTimeouts();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        });
        reaperThread.setName("QueueService-Reaper");
        reaperThread.setDaemon(true);
        reaperThread.start();
    }

    /**
     * Shut down the service (stops reaper thread).
     */
    public void shutdown() {
        running = false;
        if (reaperThread != null) {
            try {
                reaperThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Get list of all queue names.
     */
    public Set<String> getQueueNames() {
        return queues.keySet();
    }

    /**
     * Check if service is running.
     */
    public boolean isRunning() {
        return running;
    }
}
