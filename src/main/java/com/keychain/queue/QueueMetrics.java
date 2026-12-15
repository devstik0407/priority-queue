package com.keychain.queue;

/**
 * Metrics snapshot for a queue.
 */
public class QueueMetrics {
    private final String queueName;
    private final long totalEnqueued;
    private final long totalAcknowledged;
    private final long totalDLQMoved;
    private final int readyHigh;
    private final int readyMedium;
    private final int readyLow;
    private final int inFlightCount;
    private final long oldestMessageAgeSeconds;
    private final int dlqSize;
    private final long snapshotTime;

    public QueueMetrics(String queueName, long totalEnqueued, long totalAcknowledged,
                        long totalDLQMoved, int readyHigh, int readyMedium, int readyLow,
                        int inFlightCount, long oldestMessageAgeSeconds, int dlqSize) {
        this.queueName = queueName;
        this.totalEnqueued = totalEnqueued;
        this.totalAcknowledged = totalAcknowledged;
        this.totalDLQMoved = totalDLQMoved;
        this.readyHigh = readyHigh;
        this.readyMedium = readyMedium;
        this.readyLow = readyLow;
        this.inFlightCount = inFlightCount;
        this.oldestMessageAgeSeconds = oldestMessageAgeSeconds;
        this.dlqSize = dlqSize;
        this.snapshotTime = System.currentTimeMillis();
    }

    public String getQueueName() {
        return queueName;
    }

    public long getTotalEnqueued() {
        return totalEnqueued;
    }

    public long getTotalAcknowledged() {
        return totalAcknowledged;
    }

    public long getTotalDLQMoved() {
        return totalDLQMoved;
    }

    public int getReadyHigh() {
        return readyHigh;
    }

    public int getReadyMedium() {
        return readyMedium;
    }

    public int getReadyLow() {
        return readyLow;
    }

    public int getTotalReadyMessages() {
        return readyHigh + readyMedium + readyLow;
    }

    public int getInFlightCount() {
        return inFlightCount;
    }

    public long getOldestMessageAgeSeconds() {
        return oldestMessageAgeSeconds;
    }

    public int getDlqSize() {
        return dlqSize;
    }

    public long getSnapshotTime() {
        return snapshotTime;
    }

    public double getThroughputPerSecond(long timeElapsedMs) {
        if (timeElapsedMs <= 0) return 0;
        return (totalAcknowledged * 1000.0) / timeElapsedMs;
    }

    @Override
    public String toString() {
        return "QueueMetrics{" +
                "queueName='" + queueName + '\'' +
                ", totalEnqueued=" + totalEnqueued +
                ", totalAcknowledged=" + totalAcknowledged +
                ", totalDLQMoved=" + totalDLQMoved +
                ", readyMessages=" + getTotalReadyMessages() +
                " (H:" + readyHigh + " M:" + readyMedium + " L:" + readyLow + ')' +
                ", inFlightCount=" + inFlightCount +
                ", oldestMessageAgeSeconds=" + oldestMessageAgeSeconds +
                ", dlqSize=" + dlqSize +
                '}';
    }
}
