package com.keychain.queue;

import com.keychain.message.Message;
import com.keychain.message.Priority;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests for QueueService with multiple queues and concurrent operations.
 */
public class QueueServiceTest {
    private QueueService service;

    @BeforeEach
    public void setUp() {
        service = new QueueService();
    }

    @AfterEach
    public void tearDown() {
        service.shutdown();
    }

    @Test
    public void testCreateQueue() {
        QueueConfig config = QueueConfig.builder("my-queue").build();
        Queue queue = service.createQueue(config);

        assertThat(queue).isNotNull();
        assertThat(service.getQueue("my-queue")).isEqualTo(queue);
    }

    @Test
    public void testCreateQueueIdempotent() {
        QueueConfig config = QueueConfig.builder("my-queue").build();
        Queue queue1 = service.createQueue(config);
        Queue queue2 = service.createQueue(config);

        assertThat(queue1).isSameAs(queue2);
    }

    @Test
    public void testEnqueueToNonExistentQueueThrows() {
        assertThatThrownBy(() -> service.enqueue("non-existent", "test".getBytes(), Priority.HIGH, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Queue not found");
    }

    @Test
    public void testEnqueueAndDequeue() {
        QueueConfig config = QueueConfig.builder("test-queue").build();
        service.createQueue(config);

        String messageId = service.enqueue("test-queue", "payload".getBytes(), Priority.HIGH, null);
        assertThat(messageId).isNotNull();

        Message msg = service.dequeue("test-queue");
        assertThat(msg).isNotNull();
        assertThat(msg.getId()).isEqualTo(messageId);
    }

    @Test
    public void testAcknowledge() {
        QueueConfig config = QueueConfig.builder("test-queue").build();
        service.createQueue(config);

        String messageId = service.enqueue("test-queue", "payload".getBytes(), Priority.HIGH, null);
        service.dequeue("test-queue");

        boolean acked = service.acknowledge("test-queue", messageId);
        assertThat(acked).isTrue();
    }

    @Test
    public void testGetQueueMetrics() {
        QueueConfig config = QueueConfig.builder("test-queue").build();
        service.createQueue(config);

        service.enqueue("test-queue", "msg1".getBytes(), Priority.HIGH, null);
        service.enqueue("test-queue", "msg2".getBytes(), Priority.MEDIUM, null);

        Message msg = service.dequeue("test-queue");
        service.acknowledge("test-queue", msg.getId());

        QueueMetrics metrics = service.getQueueMetrics("test-queue");

        assertThat(metrics.getTotalEnqueued()).isEqualTo(2);
        assertThat(metrics.getTotalAcknowledged()).isEqualTo(1);
        assertThat(metrics.getReadyHigh()).isEqualTo(0);
        assertThat(metrics.getReadyMedium()).isEqualTo(1);
        assertThat(metrics.getInFlightCount()).isEqualTo(0);
    }

    @Test
    public void testGetAllMetrics() {
        service.createQueue(QueueConfig.builder("queue1").build());
        service.createQueue(QueueConfig.builder("queue2").build());

        service.enqueue("queue1", "msg".getBytes(), Priority.HIGH, null);
        service.enqueue("queue2", "msg".getBytes(), Priority.MEDIUM, null);

        var allMetrics = service.getAllMetrics();

        assertThat(allMetrics).hasSize(2);
        assertThat(allMetrics.get("queue1").getTotalEnqueued()).isEqualTo(1);
        assertThat(allMetrics.get("queue2").getTotalEnqueued()).isEqualTo(1);
    }

    @Test
    public void testMultipleQueuesIndependent() {
        service.createQueue(QueueConfig.builder("q1").build());
        service.createQueue(QueueConfig.builder("q2").build());

        service.enqueue("q1", "msg1".getBytes(), Priority.HIGH, null);
        service.enqueue("q2", "msg2".getBytes(), Priority.LOW, null);

        Message msg1 = service.dequeue("q1");
        Message msg2 = service.dequeue("q2");

        assertThat(msg1.getPriority()).isEqualTo(Priority.HIGH);
        assertThat(msg2.getPriority()).isEqualTo(Priority.LOW);
    }
}
