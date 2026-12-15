package com.keychain.example;

import com.keychain.queue.*;
import com.keychain.message.Priority;
import com.keychain.message.Message;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Example demonstrating producer-consumer pattern with the Queue Service.
 * Shows:
 * - Multiple producers enqueuing with different priorities
 * - Multiple consumers dequeuing and acknowledging
 * - Metrics collection
 * - Visibility timeout handling
 */
public class ProducerConsumerExample {

    public static void main(String[] args) throws InterruptedException {
        // Create service and queue
        QueueService service = new QueueService();
        QueueConfig config = QueueConfig.builder("orders")
                .visibilityTimeoutMs(5000)
                .retryLimit(3)
                .defaultTtlMs(300_000) // 5 minutes
                .build();
        service.createQueue(config);

        int numProducers = 3;
        int numConsumers = 2;
        int messagesPerProducer = 50;

        AtomicInteger totalProcessed = new AtomicInteger(0);
        CountDownLatch producerLatch = new CountDownLatch(numProducers);
        CountDownLatch consumerLatch = new CountDownLatch(numConsumers);

        System.out.println("Starting producer-consumer example...");
        System.out.println("Producers: " + numProducers + ", Consumers: " + numConsumers);
        System.out.println("Messages per producer: " + messagesPerProducer);
        System.out.println();

        long startTime = System.currentTimeMillis();

        // Start producers
        for (int p = 0; p < numProducers; p++) {
            final int producerId = p;
            new Thread(() -> produceMessages(service, "orders", producerId, messagesPerProducer, producerLatch)).start();
        }

        // Start consumers
        for (int c = 0; c < numConsumers; c++) {
            final int consumerId = c;
            new Thread(() -> consumeMessages(service, "orders", consumerId, totalProcessed, consumerLatch, producerLatch)).start();
        }

        // Wait for producers to finish
        producerLatch.await();
        System.out.println("\nAll producers finished. Waiting for consumers...");

        // Wait for consumers to finish
        consumerLatch.await();

        long endTime = System.currentTimeMillis();
        long elapsedMs = endTime - startTime;

        // Print final metrics
        System.out.println("\n=== Final Metrics ===");
        QueueMetrics metrics = service.getQueueMetrics("orders");
        System.out.println(metrics);
        System.out.println("Total processed: " + totalProcessed.get());
        System.out.println("Elapsed time: " + elapsedMs + " ms");
        System.out.println("Throughput: " + String.format("%.2f", metrics.getThroughputPerSecond(elapsedMs)) + " msgs/sec");

        service.shutdown();
    }

    private static void produceMessages(QueueService service, String queueName, int producerId,
                                       int messageCount, CountDownLatch latch) {
        try {
            Priority[] priorities = {Priority.LOW, Priority.MEDIUM, Priority.HIGH};
            for (int i = 0; i < messageCount; i++) {
                Priority priority = priorities[i % priorities.length];
                String payload = String.format("producer-%d-msg-%d (priority: %s)", producerId, i, priority);
                String messageId = service.enqueue(queueName, payload.getBytes(), priority, null);

                if ((i + 1) % 10 == 0) {
                    System.out.println("Producer-" + producerId + " enqueued " + (i + 1) + " messages");
                }
            }
        } finally {
            latch.countDown();
        }
    }

    private static void consumeMessages(QueueService service, String queueName, int consumerId,
                                       AtomicInteger totalProcessed, CountDownLatch consumerLatch,
                                       CountDownLatch producerLatch) {
        try {
            int processed = 0;
            int emptyChecks = 0;
            int maxEmptyChecks = 20; // Check empty queue up to 20 times before giving up

            while (true) {
                Message msg = service.dequeue(queueName);
                if (msg != null) {
                    processed++;
                    totalProcessed.incrementAndGet();
                    emptyChecks = 0; // Reset counter

                    // Simulate processing
                    try {
                        Thread.sleep(10 + (long)(Math.random() * 20));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }

                    // Acknowledge
                    service.acknowledge(queueName, msg.getId());

                    if (processed % 10 == 0) {
                        System.out.println("Consumer-" + consumerId + " processed " + processed + " messages");
                    }
                } else {
                    // Queue is empty
                    if (producerLatch.getCount() == 0) {
                        // Producers are done
                        emptyChecks++;
                        if (emptyChecks >= maxEmptyChecks) {
                            break;
                        }
                    }
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }

            System.out.println("Consumer-" + consumerId + " finished. Total processed: " + processed);
        } finally {
            consumerLatch.countDown();
        }
    }
}
