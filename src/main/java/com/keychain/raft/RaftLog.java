package com.keychain.raft;

import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * In-memory Raft log for replicating state machine operations.
 * In production, this should be persisted to disk.
 */
public class RaftLog {
    // Log entries: index 1 onwards (index 0 is unused)
    private final List<LogEntry> entries;

    // Index of highest log entry applied to state machine
    private volatile long lastApplied;

    // Index of highest log entry known to be committed
    private volatile long commitIndex;

    public RaftLog() {
        this.entries = new CopyOnWriteArrayList<>();
        this.lastApplied = 0;
        this.commitIndex = 0;
    }

    /**
     * Append a new entry to the log.
     */
    public synchronized LogEntry append(long term, String operationType, byte[] data) {
        long index = entries.size() + 1;  // 1-indexed
        LogEntry entry = new LogEntry(term, index, operationType, data, System.currentTimeMillis());
        entries.add(entry);
        return entry;
    }

    /**
     * Get entry at specific index (1-indexed).
     */
    public LogEntry getEntry(long index) {
        if (index < 1 || index > entries.size()) {
            return null;
        }
        return entries.get((int)(index - 1));
    }

    /**
     * Get entries from startIndex (inclusive) to endIndex (exclusive), 1-indexed.
     */
    public List<LogEntry> getEntries(long startIndex, long endIndex) {
        List<LogEntry> result = new ArrayList<>();
        for (long i = Math.max(1, startIndex); i < endIndex && i <= entries.size(); i++) {
            result.add(entries.get((int)(i - 1)));
        }
        return result;
    }

    /**
     * Get all entries starting from index (1-indexed).
     */
    public List<LogEntry> getEntriesFrom(long startIndex) {
        return getEntries(startIndex, entries.size() + 1);
    }

    /**
     * Remove entries from index onwards. Used when follower has conflicting entries.
     */
    public synchronized void removeFrom(long index) {
        if (index < 1) return;

        while (entries.size() >= index) {
            entries.remove(entries.size() - 1);
        }
    }

    /**
     * Get the last log index.
     */
    public long getLastIndex() {
        return entries.size();
    }

    /**
     * Get the last log term.
     */
    public long getLastTerm() {
        if (entries.isEmpty()) {
            return 0;
        }
        return entries.get(entries.size() - 1).getTerm();
    }

    /**
     * Get the term of entry at index.
     */
    public long getTermAt(long index) {
        LogEntry entry = getEntry(index);
        return entry != null ? entry.getTerm() : 0;
    }

    /**
     * Set the commit index and return newly committed entries.
     */
    public synchronized List<LogEntry> setCommitIndex(long newCommitIndex) {
        List<LogEntry> committed = new ArrayList<>();

        if (newCommitIndex > commitIndex) {
            for (long i = commitIndex + 1; i <= newCommitIndex && i <= entries.size(); i++) {
                committed.add(entries.get((int)(i - 1)));
            }
            commitIndex = newCommitIndex;
        }

        return committed;
    }

    /**
     * Get current commit index.
     */
    public long getCommitIndex() {
        return commitIndex;
    }

    /**
     * Mark entries as applied.
     */
    public void setLastApplied(long index) {
        lastApplied = Math.max(lastApplied, index);
    }

    /**
     * Get last applied index.
     */
    public long getLastApplied() {
        return lastApplied;
    }

    /**
     * Get the size of the log.
     */
    public int size() {
        return entries.size();
    }

    /**
     * Clear the log. Used for testing or snapshot recovery.
     */
    public synchronized void clear() {
        entries.clear();
        lastApplied = 0;
        commitIndex = 0;
    }

    @Override
    public String toString() {
        return "RaftLog{" +
                "size=" + entries.size() +
                ", lastIndex=" + getLastIndex() +
                ", lastTerm=" + getLastTerm() +
                ", commitIndex=" + commitIndex +
                ", lastApplied=" + lastApplied +
                '}';
    }

    /**
     * Represents a single log entry in the Raft log.
     */
    public static class LogEntry {
        private final long term;
        private final long index;
        private final String operationType;
        private final byte[] data;
        private final long timestamp;

        public LogEntry(long term, long index, String operationType, byte[] data, long timestamp) {
            this.term = term;
            this.index = index;
            this.operationType = operationType;
            this.data = data;
            this.timestamp = timestamp;
        }

        public long getTerm() {
            return term;
        }

        public long getIndex() {
            return index;
        }

        public String getOperationType() {
            return operationType;
        }

        public byte[] getData() {
            return data;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public String toString() {
            return "LogEntry{" +
                    "term=" + term +
                    ", index=" + index +
                    ", operation='" + operationType + '\'' +
                    ", timestamp=" + timestamp +
                    '}';
        }
    }
}
