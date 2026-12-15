package com.keychain.message;

/**
 * Priority levels for messages in the queue.
 * Higher level = higher priority.
 */
public enum Priority {
    LOW(0),
    MEDIUM(1),
    HIGH(2);

    private final int level;

    Priority(int level) {
        this.level = level;
    }

    public int getLevel() {
        return level;
    }
}
