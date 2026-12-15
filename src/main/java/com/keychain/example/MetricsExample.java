package com.keychain.example;

import com.keychain.queue.*;
import com.keychain.message.Message;
import com.keychain.message.Priority;

/**
 * Example demonstrating metrics emission in various formats.
 * Shows how to export metrics to monitoring systems.
 */
public class MetricsExample {

    public static void main(String[] args) throws InterruptedException {
        // Create service and queue
        QueueService service = new QueueService();
        QueueConfig config = QueueConfig.builder("example-queue")
                .visibilityTimeoutMs(5000)
                .retryLimit(3)
                .build();
        service.createQueue(config);

        // Enqueue some messages with different priorities
        System.out.println("Enqueuing messages...\n");
        service.enqueue("example-queue", "HIGH priority task".getBytes(), Priority.HIGH, null);
        service.enqueue("example-queue", "MEDIUM priority task".getBytes(), Priority.MEDIUM, null);
        service.enqueue("example-queue", "LOW priority task".getBytes(), Priority.LOW, null);
        service.enqueue("example-queue", "HIGH priority task 2".getBytes(), Priority.HIGH, null);

        // Dequeue some messages
        System.out.println("Dequeuing messages...\n");
        Message msg1 = service.dequeue("example-queue");
        Message msg2 = service.dequeue("example-queue");

        // Acknowledge one
        if (msg1 != null) {
            service.acknowledge("example-queue", msg1.getId());
            System.out.println("Acknowledged: " + msg1.getId() + "\n");
        }

        // Create metrics exporter
        MetricsExporter exporter = new MetricsExporter(service);

        // Export in different formats
        System.out.println("=== PROMETHEUS FORMAT ===");
        System.out.println(exporter.exportPrometheus());

        System.out.println("\n=== JSON FORMAT ===");
        System.out.println(exporter.exportJSON());

        System.out.println("\n=== PLAIN TEXT FORMAT ===");
        System.out.println(exporter.exportPlainText());

        // Clean up
        service.shutdown();
    }
}
