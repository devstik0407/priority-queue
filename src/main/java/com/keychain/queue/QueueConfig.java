package com.keychain.queue;

/**
 * Configuration for a queue.
 */
public class QueueConfig {
    private final String name;
    private final long visibilityTimeoutMs;
    private final int retryLimit;
    private final long defaultTtlMs;

    private QueueConfig(String name, long visibilityTimeoutMs, int retryLimit, long defaultTtlMs) {
        this.name = name;
        this.visibilityTimeoutMs = visibilityTimeoutMs;
        this.retryLimit = retryLimit;
        this.defaultTtlMs = defaultTtlMs;
    }

    public String getName() {
        return name;
    }

    public long getVisibilityTimeoutMs() {
        return visibilityTimeoutMs;
    }

    public int getRetryLimit() {
        return retryLimit;
    }

    public long getDefaultTtlMs() {
        return defaultTtlMs;
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public static class Builder {
        private final String name;
        private long visibilityTimeoutMs = 30_000;
        private int retryLimit = 3;
        private long defaultTtlMs = 86_400_000;

        public Builder(String name) {
            this.name = name;
        }

        public Builder visibilityTimeoutMs(long ms) {
            this.visibilityTimeoutMs = ms;
            return this;
        }

        public Builder retryLimit(int limit) {
            this.retryLimit = limit;
            return this;
        }

        public Builder defaultTtlMs(long ms) {
            this.defaultTtlMs = ms;
            return this;
        }

        public QueueConfig build() {
            return new QueueConfig(name, visibilityTimeoutMs, retryLimit, defaultTtlMs);
        }
    }
}
