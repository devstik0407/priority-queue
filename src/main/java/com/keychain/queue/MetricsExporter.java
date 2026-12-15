package com.keychain.queue;

import java.util.Map;

/**
 * Exports queue metrics in Prometheus text format.
 * Can be used to expose metrics to monitoring systems.
 */
public class MetricsExporter {
    private final QueueService queueService;

    public MetricsExporter(QueueService queueService) {
        this.queueService = queueService;
    }

    /**
     * Export all metrics in Prometheus text format.
     * Can be scraped by Prometheus or other monitoring systems.
     *
     * Example output:
     * # HELP keychain_queue_enqueued_total Total messages enqueued
     * # TYPE keychain_queue_enqueued_total counter
     * keychain_queue_enqueued_total{queue="orders"} 1000
     * ...
     */
    public String exportPrometheus() {
        StringBuilder sb = new StringBuilder();
        Map<String, QueueMetrics> allMetrics = queueService.getAllMetrics();

        // Headers for each metric type
        sb.append("# HELP keychain_queue_enqueued_total Total messages enqueued\n");
        sb.append("# TYPE keychain_queue_enqueued_total counter\n");
        for (QueueMetrics m : allMetrics.values()) {
            sb.append(String.format("keychain_queue_enqueued_total{queue=\"%s\"} %d\n",
                    m.getQueueName(), m.getTotalEnqueued()));
        }

        sb.append("\n# HELP keychain_queue_acknowledged_total Total messages acknowledged\n");
        sb.append("# TYPE keychain_queue_acknowledged_total counter\n");
        for (QueueMetrics m : allMetrics.values()) {
            sb.append(String.format("keychain_queue_acknowledged_total{queue=\"%s\"} %d\n",
                    m.getQueueName(), m.getTotalAcknowledged()));
        }

        sb.append("\n# HELP keychain_queue_dlq_moved_total Total messages moved to DLQ\n");
        sb.append("# TYPE keychain_queue_dlq_moved_total counter\n");
        for (QueueMetrics m : allMetrics.values()) {
            sb.append(String.format("keychain_queue_dlq_moved_total{queue=\"%s\"} %d\n",
                    m.getQueueName(), m.getTotalDLQMoved()));
        }

        sb.append("\n# HELP keychain_queue_ready_messages Current ready messages by priority\n");
        sb.append("# TYPE keychain_queue_ready_messages gauge\n");
        for (QueueMetrics m : allMetrics.values()) {
            sb.append(String.format("keychain_queue_ready_messages{queue=\"%s\",priority=\"HIGH\"} %d\n",
                    m.getQueueName(), m.getReadyHigh()));
            sb.append(String.format("keychain_queue_ready_messages{queue=\"%s\",priority=\"MEDIUM\"} %d\n",
                    m.getQueueName(), m.getReadyMedium()));
            sb.append(String.format("keychain_queue_ready_messages{queue=\"%s\",priority=\"LOW\"} %d\n",
                    m.getQueueName(), m.getReadyLow()));
        }

        sb.append("\n# HELP keychain_queue_in_flight Current in-flight messages\n");
        sb.append("# TYPE keychain_queue_in_flight gauge\n");
        for (QueueMetrics m : allMetrics.values()) {
            sb.append(String.format("keychain_queue_in_flight{queue=\"%s\"} %d\n",
                    m.getQueueName(), m.getInFlightCount()));
        }

        sb.append("\n# HELP keychain_queue_oldest_message_age_seconds Age of oldest ready message\n");
        sb.append("# TYPE keychain_queue_oldest_message_age_seconds gauge\n");
        for (QueueMetrics m : allMetrics.values()) {
            long age = m.getOldestMessageAgeSeconds();
            if (age >= 0) {
                sb.append(String.format("keychain_queue_oldest_message_age_seconds{queue=\"%s\"} %d\n",
                        m.getQueueName(), age));
            }
        }

        sb.append("\n# HELP keychain_queue_dlq_size Current dead-letter queue size\n");
        sb.append("# TYPE keychain_queue_dlq_size gauge\n");
        for (QueueMetrics m : allMetrics.values()) {
            sb.append(String.format("keychain_queue_dlq_size{queue=\"%s\"} %d\n",
                    m.getQueueName(), m.getDlqSize()));
        }

        return sb.toString();
    }

    /**
     * Export metrics in simple JSON-like format for easier parsing.
     */
    public String exportJSON() {
        StringBuilder sb = new StringBuilder();
        Map<String, QueueMetrics> allMetrics = queueService.getAllMetrics();

        sb.append("{\n");
        sb.append("  \"timestamp\": ").append(System.currentTimeMillis()).append(",\n");
        sb.append("  \"queues\": [\n");

        int count = 0;
        for (QueueMetrics m : allMetrics.values()) {
            if (count > 0) sb.append(",\n");
            sb.append("    {\n");
            sb.append("      \"name\": \"").append(m.getQueueName()).append("\",\n");
            sb.append("      \"totalEnqueued\": ").append(m.getTotalEnqueued()).append(",\n");
            sb.append("      \"totalAcknowledged\": ").append(m.getTotalAcknowledged()).append(",\n");
            sb.append("      \"totalDLQMoved\": ").append(m.getTotalDLQMoved()).append(",\n");
            sb.append("      \"ready\": {\n");
            sb.append("        \"HIGH\": ").append(m.getReadyHigh()).append(",\n");
            sb.append("        \"MEDIUM\": ").append(m.getReadyMedium()).append(",\n");
            sb.append("        \"LOW\": ").append(m.getReadyLow()).append("\n");
            sb.append("      },\n");
            sb.append("      \"inFlight\": ").append(m.getInFlightCount()).append(",\n");
            sb.append("      \"oldestMessageAgeSeconds\": ").append(m.getOldestMessageAgeSeconds()).append(",\n");
            sb.append("      \"dlqSize\": ").append(m.getDlqSize()).append("\n");
            sb.append("    }");
            count++;
        }

        sb.append("\n  ]\n");
        sb.append("}\n");

        return sb.toString();
    }

    /**
     * Export metrics in human-readable format.
     */
    public String exportPlainText() {
        StringBuilder sb = new StringBuilder();
        Map<String, QueueMetrics> allMetrics = queueService.getAllMetrics();

        sb.append("=== Keychain Queue Metrics ===\n");
        sb.append("Timestamp: ").append(System.currentTimeMillis()).append("\n\n");

        for (QueueMetrics m : allMetrics.values()) {
            sb.append("Queue: ").append(m.getQueueName()).append("\n");
            sb.append("  Enqueued:  ").append(m.getTotalEnqueued()).append("\n");
            sb.append("  Acked:     ").append(m.getTotalAcknowledged()).append("\n");
            sb.append("  DLQ:       ").append(m.getTotalDLQMoved()).append("\n");
            sb.append("  Ready:\n");
            sb.append("    HIGH:    ").append(m.getReadyHigh()).append("\n");
            sb.append("    MEDIUM:  ").append(m.getReadyMedium()).append("\n");
            sb.append("    LOW:     ").append(m.getReadyLow()).append("\n");
            sb.append("  In-Flight: ").append(m.getInFlightCount()).append("\n");
            sb.append("  Oldest Msg Age: ").append(m.getOldestMessageAgeSeconds()).append("s\n");
            sb.append("  DLQ Size:  ").append(m.getDlqSize()).append("\n");
            sb.append("\n");
        }

        return sb.toString();
    }
}
