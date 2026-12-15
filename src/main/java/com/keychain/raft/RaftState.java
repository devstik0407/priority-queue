package com.keychain.raft;

/**
 * Persistent Raft state that must be saved before responding to RPCs.
 * These values should be persisted to stable storage.
 */
public class RaftState {
    private long currentTerm;
    private String votedFor;

    public RaftState() {
        this.currentTerm = 0;
        this.votedFor = null;
    }

    public long getCurrentTerm() {
        return currentTerm;
    }

    public void setCurrentTerm(long term) {
        this.currentTerm = term;
    }

    public String getVotedFor() {
        return votedFor;
    }

    public void setVotedFor(String nodeId) {
        this.votedFor = nodeId;
    }

    public void clearVotedFor() {
        this.votedFor = null;
    }

    public synchronized void updateTerm(long newTerm) {
        if (newTerm > currentTerm) {
            currentTerm = newTerm;
            votedFor = null;  // Clear voted_for when term changes
        }
    }

    @Override
    public String toString() {
        return "RaftState{" +
                "currentTerm=" + currentTerm +
                ", votedFor='" + votedFor + '\'' +
                '}';
    }
}
