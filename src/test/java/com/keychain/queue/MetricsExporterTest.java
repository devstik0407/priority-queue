package com.keychain.queue;

import com.keychain.message.Message;
import com.keychain.message.Priority;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests for MetricsExporter.
 * Verifies metrics export in various formats.
 */
public class MetricsExporterTest {
    private QueueService service;
    private MetricsExporter exporter;

    @BeforeEach
    public void setUp() {
        service = new QueueService();
        service.createQueue(QueueConfig.builder("test-queue").build());
        exporter = new MetricsExporter(service);
    }

    @AfterEach
    public void tearDown() {
        service.shutdown();
    }

    @Test
    public void testExportPrometheus() {
        service.enqueue("test-queue", "msg1".getBytes(), Priority.HIGH, null);
        service.enqueue("test-queue", "msg2".getBytes(), Priority.MEDIUM, null);
        service.dequeue("test-queue");

        String prometheus = exporter.exportPrometheus();

        assertThat(prometheus).contains("# HELP keychain_queue_enqueued_total");
        assertThat(prometheus).contains("# TYPE keychain_queue_enqueued_total counter");
        assertThat(prometheus).contains("keychain_queue_enqueued_total{queue=\"test-queue\"} 2");
        assertThat(prometheus).contains("keychain_queue_acknowledged_total{queue=\"test-queue\"} 0");
        assertThat(prometheus).contains("keychain_queue_in_flight{queue=\"test-queue\"} 1");
        assertThat(prometheus).contains("priority=\"HIGH\"");
        assertThat(prometheus).contains("priority=\"MEDIUM\"");
        assertThat(prometheus).contains("priority=\"LOW\"");
    }

    @Test
    public void testExportPrometheusMultipleQueues() {
        service.createQueue(QueueConfig.builder("queue-2").build());

        service.enqueue("test-queue", "msg".getBytes(), Priority.HIGH, null);
        service.enqueue("queue-2", "msg".getBytes(), Priority.MEDIUM, null);

        String prometheus = exporter.exportPrometheus();

        assertThat(prometheus).contains("keychain_queue_enqueued_total{queue=\"test-queue\"} 1");
        assertThat(prometheus).contains("keychain_queue_enqueued_total{queue=\"queue-2\"} 1");
    }

    @Test
    public void testExportJSON() {
        service.enqueue("test-queue", "msg1".getBytes(), Priority.HIGH, null);
        service.enqueue("test-queue", "msg2".getBytes(), Priority.LOW, null);

        String json = exporter.exportJSON();

        assertThat(json).contains("\"timestamp\"");
        assertThat(json).contains("\"queues\"");
        assertThat(json).contains("\"name\": \"test-queue\"");
        assertThat(json).contains("\"totalEnqueued\": 2");
        assertThat(json).contains("\"HIGH\": 1");
        assertThat(json).contains("\"LOW\": 1");
        assertThat(json).contains("\"totalAcknowledged\": 0");
    }

    @Test
    public void testExportJSON_ValidJSON() {
        service.enqueue("test-queue", "msg".getBytes(), Priority.HIGH, null);
        String json = exporter.exportJSON();

        // Should be valid JSON structure
        assertThat(json).startsWith("{");
        assertThat(json).endsWith("}\n");
        assertThat(json).contains("\"queues\":");
        assertThat(json).contains("\"name\":");
    }

    @Test
    public void testExportPlainText() {
        service.enqueue("test-queue", "msg1".getBytes(), Priority.HIGH, null);
        service.enqueue("test-queue", "msg2".getBytes(), Priority.MEDIUM, null);

        String plainText = exporter.exportPlainText();

        assertThat(plainText).contains("=== Keychain Queue Metrics ===");
        assertThat(plainText).contains("Queue: test-queue");
        assertThat(plainText).contains("Enqueued:  2");
        assertThat(plainText).contains("Acked:     0");
        assertThat(plainText).contains("HIGH:");
        assertThat(plainText).contains("MEDIUM:");
        assertThat(plainText).contains("LOW:");
    }

    @Test
    public void testExportAfterAcknowledge() {
        String id = service.enqueue("test-queue", "msg".getBytes(), Priority.HIGH, null);
        Message msg = service.dequeue("test-queue");
        service.acknowledge("test-queue", msg.getId());

        String prometheus = exporter.exportPrometheus();

        assertThat(prometheus).contains("keychain_queue_acknowledged_total{queue=\"test-queue\"} 1");
        assertThat(prometheus).contains("keychain_queue_in_flight{queue=\"test-queue\"} 0");
    }

    @Test
    public void testExportIncludesAllMetricTypes() {
        service.enqueue("test-queue", "msg".getBytes(), Priority.HIGH, null);

        String prometheus = exporter.exportPrometheus();

        // Should include all 7 metric types
        assertThat(prometheus).contains("keychain_queue_enqueued_total");
        assertThat(prometheus).contains("keychain_queue_acknowledged_total");
        assertThat(prometheus).contains("keychain_queue_dlq_moved_total");
        assertThat(prometheus).contains("keychain_queue_ready_messages");
        assertThat(prometheus).contains("keychain_queue_in_flight");
        assertThat(prometheus).contains("keychain_queue_oldest_message_age_seconds");
        assertThat(prometheus).contains("keychain_queue_dlq_size");
    }
}
