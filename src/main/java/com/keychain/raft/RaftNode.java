package com.keychain.raft;

import com.keychain.grpc.api.RaftConsensusGrpc;
import io.grpc.stub.StreamObserver;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Raft consensus engine for distributed state machine replication.
 * Maintains consistency across cluster by electing a leader and replicating log entries.
 */
public class RaftNode {
    private static final Logger logger = Logger.getLogger(RaftNode.class.getName());

    // Node identity
    private final String nodeId;
    private final Set<String> clusterNodes;

    // Raft state (persistent)
    private final RaftState state;
    private final RaftLog log;

    // Volatile state
    private volatile RaftRole role;
    private volatile String leaderId;
    private volatile long commitIndex;
    private volatile long lastApplied;

    // Channel manager for gRPC communication
    private RaftChannelManager channelManager;

    // Leader-only state
    private final Map<String, Long> nextIndex;
    private final Map<String, Long> matchIndex;

    // Election timeout and heartbeat
    private volatile long lastHeartbeat;
    private final long electionTimeoutMs;
    private final long heartbeatIntervalMs;
    private final ScheduledExecutorService executor;

    // State machine operations
    private final List<StateChangeListener> listeners;

    public enum RaftRole {
        FOLLOWER,
        CANDIDATE,
        LEADER
    }

    public RaftNode(String nodeId, Set<String> clusterNodes, long electionTimeoutMs, long heartbeatIntervalMs) {
        this.nodeId = nodeId;
        this.clusterNodes = new HashSet<>(clusterNodes);
        this.clusterNodes.remove(nodeId);  // Remove self
        this.state = new RaftState();
        this.log = new RaftLog();
        this.role = RaftRole.FOLLOWER;
        this.leaderId = null;
        this.commitIndex = 0;
        this.lastApplied = 0;
        this.nextIndex = new ConcurrentHashMap<>();
        this.matchIndex = new ConcurrentHashMap<>();
        this.listeners = new CopyOnWriteArrayList<>();
        this.electionTimeoutMs = electionTimeoutMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.lastHeartbeat = System.currentTimeMillis();
        this.executor = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "RaftNode-" + nodeId);
            t.setDaemon(true);
            return t;
        });

        // Start election timeout checker
        startElectionTimer();
    }

    // ==================== Election & Role Management ====================

    /**
     * Start election timer that triggers leader election when no heartbeat.
     */
    private void startElectionTimer() {
        executor.scheduleAtFixedRate(this::checkElectionTimeout,
                electionTimeoutMs, electionTimeoutMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Check if election timeout has been exceeded.
     */
    private void checkElectionTimeout() {
        if (role == RaftRole.LEADER) {
            return;  // Leaders don't participate in elections
        }

        long timeSinceLastHeartbeat = System.currentTimeMillis() - lastHeartbeat;
        if (timeSinceLastHeartbeat > electionTimeoutMs) {
            startElection();
        }
    }

    /**
     * Start a leader election.
     */
    public synchronized void startElection() {
        if (role == RaftRole.LEADER) {
            return;  // Current leader doesn't start election
        }

        state.updateTerm(state.getCurrentTerm() + 1);
        role = RaftRole.CANDIDATE;
        leaderId = null;
        state.setVotedFor(nodeId);  // Vote for self
        lastHeartbeat = System.currentTimeMillis();

        logger.info(nodeId + " starting election for term " + state.getCurrentTerm());

        // Reset vote counters
        int votesNeeded = (clusterNodes.size() + 1) / 2;  // Majority
        int votesReceived = 1;  // Vote for self

        // Request votes from all other nodes
        Map<String, CompletableFuture<Boolean>> voteRequests = new HashMap<>();
        for (String peer : clusterNodes) {
            CompletableFuture<Boolean> voteFuture = requestVoteAsync(peer, state.getCurrentTerm());
            voteRequests.put(peer, voteFuture);
        }

        // Wait for vote responses
        executor.submit(() -> {
            int votes = 1;  // Self vote
            for (Map.Entry<String, CompletableFuture<Boolean>> entry : voteRequests.entrySet()) {
                try {
                    if (entry.getValue().get(electionTimeoutMs, TimeUnit.MILLISECONDS)) {
                        votes++;
                    }
                } catch (Exception e) {
                    logger.log(Level.WARNING, "Failed to get vote from " + entry.getKey(), e);
                }
            }

            // Check if won election
            if (votes > votesNeeded && role == RaftRole.CANDIDATE) {
                becomeLeader();
            }
        });
    }

    /**
     * Transition to leader role.
     */
    private synchronized void becomeLeader() {
        role = RaftRole.LEADER;
        leaderId = nodeId;
        logger.info(nodeId + " became leader for term " + state.getCurrentTerm());

        // Initialize leader state
        for (String peer : clusterNodes) {
            nextIndex.put(peer, log.getLastIndex() + 1);
            matchIndex.put(peer, 0L);
        }

        // Start sending heartbeats
        startHeartbeats();

        notifyListeners(RaftRole.LEADER);
    }

    /**
     * Start sending periodic heartbeats to followers.
     */
    private void startHeartbeats() {
        executor.scheduleAtFixedRate(this::sendHeartbeats,
                heartbeatIntervalMs, heartbeatIntervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Send heartbeats (empty AppendEntries) to all followers.
     */
    private void sendHeartbeats() {
        if (role != RaftRole.LEADER) {
            return;
        }

        for (String peer : clusterNodes) {
            executor.submit(() -> sendAppendEntries(peer));
        }
    }

    // ==================== RPC Handlers ====================

    /**
     * Handle RequestVote RPC from candidate.
     */
    public synchronized RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
        // Update term
        if (request.term > state.getCurrentTerm()) {
            state.updateTerm(request.term);
            role = RaftRole.FOLLOWER;
            leaderId = null;
        }

        // Check if should grant vote
        boolean voteGranted = false;
        if (request.term >= state.getCurrentTerm() &&
                (state.getVotedFor() == null || state.getVotedFor().equals(request.candidateId)) &&
                request.lastLogTerm >= log.getLastTerm() &&
                request.lastLogIndex >= log.getLastIndex()) {
            state.setVotedFor(request.candidateId);
            voteGranted = true;
            lastHeartbeat = System.currentTimeMillis();
        }

        return new RequestVoteResponse(state.getCurrentTerm(), voteGranted);
    }

    /**
     * Handle AppendEntries RPC from leader.
     */
    public synchronized AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
        // Update term
        if (request.term > state.getCurrentTerm()) {
            state.updateTerm(request.term);
            role = RaftRole.FOLLOWER;
            state.clearVotedFor();
        }

        lastHeartbeat = System.currentTimeMillis();
        leaderId = request.leaderId;

        // Check if previous log entry matches
        if (request.prevLogIndex > 0) {
            if (request.prevLogIndex > log.getLastIndex()) {
                return new AppendEntriesResponse(state.getCurrentTerm(), false,
                        log.getLastIndex(), "Previous log index not found");
            }

            if (log.getTermAt(request.prevLogIndex) != request.prevLogTerm) {
                return new AppendEntriesResponse(state.getCurrentTerm(), false,
                        log.getLastIndex(), "Previous log term mismatch");
            }
        }

        // Append new entries
        for (int i = 0; i < request.entries.size(); i++) {
            RaftLog.LogEntry entry = request.entries.get(i);
            long index = request.prevLogIndex + 1 + i;

            if (index <= log.getLastIndex()) {
                // Check for conflicting entry
                if (log.getTermAt(index) != entry.getTerm()) {
                    log.removeFrom(index);
                    log.append(entry.getTerm(), entry.getOperationType(), entry.getData());
                }
            } else {
                // Append new entry
                log.append(entry.getTerm(), entry.getOperationType(), entry.getData());
            }
        }

        // Update commit index
        if (request.leaderCommit > commitIndex) {
            long newCommitIndex = Math.min(request.leaderCommit, log.getLastIndex());
            List<RaftLog.LogEntry> committedEntries = log.setCommitIndex(newCommitIndex);
            applyCommittedEntries(committedEntries);
        }

        return new AppendEntriesResponse(state.getCurrentTerm(), true, log.getLastIndex(), "");
    }

    // ==================== Log Replication ====================

    /**
     * Append an entry to the log (leader only).
     */
    public RaftLog.LogEntry appendEntry(String operationType, byte[] data) {
        if (role != RaftRole.LEADER) {
            throw new IllegalStateException("Only leader can append entries");
        }

        RaftLog.LogEntry entry = log.append(state.getCurrentTerm(), operationType, data);
        logger.info(nodeId + " appended entry: " + entry);
        return entry;
    }

    /**
     * Send AppendEntries RPC to a peer.
     */
    private void sendAppendEntries(String peer) {
        if (role != RaftRole.LEADER) {
            return;
        }

        Long nextIdx = nextIndex.get(peer);
        if (nextIdx == null) {
            nextIdx = log.getLastIndex() + 1;
        }

        List<RaftLog.LogEntry> entries = log.getEntriesFrom(nextIdx);
        long prevLogIndex = nextIdx - 1;
        long prevLogTerm = log.getTermAt(prevLogIndex);

        // Send async
        CompletableFuture.supplyAsync(() -> {
            try {
                if (channelManager == null) {
                    logger.warning("Channel manager not initialized for AppendEntries to " + peer);
                    return new AppendEntriesResponse(state.getCurrentTerm(), false, 0, "Channel manager not initialized");
                }

                // Create gRPC stub
                io.grpc.Channel channel = channelManager.getChannel(peer);
                RaftConsensusGrpc.RaftConsensusBlockingStub stub =
                    RaftConsensusGrpc.newBlockingStub(channel);

                // Convert entries to proto format
                java.util.List<com.keychain.grpc.api.LogEntry> protoEntries = new java.util.ArrayList<>();
                for (RaftLog.LogEntry entry : entries) {
                    protoEntries.add(com.keychain.grpc.api.LogEntry.newBuilder()
                            .setTerm(entry.getTerm())
                            .setIndex(entry.getIndex())
                            .setOperationType(entry.getOperationType())
                            .setData(com.google.protobuf.ByteString.copyFrom(entry.getData()))
                            .setTimestamp(entry.getTimestamp())
                            .build());
                }

                // Build request
                com.keychain.grpc.api.AppendEntriesRequest grpcRequest = com.keychain.grpc.api.AppendEntriesRequest.newBuilder()
                        .setTerm(state.getCurrentTerm())
                        .setLeaderId(nodeId)
                        .setPrevLogIndex(prevLogIndex)
                        .setPrevLogTerm(prevLogTerm)
                        .addAllEntries(protoEntries)
                        .setLeaderCommit(commitIndex)
                        .build();

                // Send RPC with timeout
                com.keychain.grpc.api.AppendEntriesResponse grpcResponse = stub
                        .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                        .appendEntries(grpcRequest);

                // Convert back to internal format
                return new RaftNode.AppendEntriesResponse(
                        grpcResponse.getTerm(),
                        grpcResponse.getSuccess(),
                        grpcResponse.getLastLogIndex(),
                        grpcResponse.getError());

            } catch (io.grpc.StatusRuntimeException e) {
                logger.log(Level.WARNING, "AppendEntries RPC failed for " + peer + ": " + e.getStatus(), e);
                return new RaftNode.AppendEntriesResponse(state.getCurrentTerm(), false, 0, e.getStatus().toString());
            } catch (Exception e) {
                logger.log(Level.WARNING, "Failed to send AppendEntries to " + peer, e);
                return new RaftNode.AppendEntriesResponse(state.getCurrentTerm(), false, 0, e.getMessage());
            }
        }, executor).thenAccept(response -> handleAppendEntriesResponse(peer, response));
    }

    /**
     * Handle AppendEntries response from peer.
     */
    private synchronized void handleAppendEntriesResponse(String peer, AppendEntriesResponse response) {
        if (response.term > state.getCurrentTerm()) {
            state.updateTerm(response.term);
            role = RaftRole.FOLLOWER;
            leaderId = null;
            return;
        }

        if (role != RaftRole.LEADER) {
            return;
        }

        if (response.success) {
            nextIndex.put(peer, response.lastLogIndex + 1);
            matchIndex.put(peer, response.lastLogIndex);

            // Check if can advance commitIndex
            advanceCommitIndex();
        } else {
            // Decrement nextIndex and retry
            Long currentNext = nextIndex.getOrDefault(peer, 1L);
            nextIndex.put(peer, Math.max(1, currentNext - 1));
        }
    }

    /**
     * Advance commit index when majority has replicated entries.
     */
    private void advanceCommitIndex() {
        List<Long> replicationIndices = new ArrayList<>(matchIndex.values());
        replicationIndices.sort(Collections.reverseOrder());

        if (replicationIndices.size() >= clusterNodes.size() / 2) {
            long majorityIndex = replicationIndices.get(clusterNodes.size() / 2);

            if (majorityIndex > commitIndex && log.getTermAt(majorityIndex) == state.getCurrentTerm()) {
                List<RaftLog.LogEntry> committedEntries = log.setCommitIndex(majorityIndex);
                applyCommittedEntries(committedEntries);
            }
        }
    }

    // ==================== State Machine ====================

    /**
     * Apply committed entries to state machine.
     */
    private void applyCommittedEntries(List<RaftLog.LogEntry> entries) {
        for (RaftLog.LogEntry entry : entries) {
            lastApplied = entry.getIndex();
            notifyListeners(entry.getOperationType(), entry.getData());
        }
    }

    // ==================== Async RPC Methods ====================

    /**
     * Request vote from peer asynchronously.
     */
    private CompletableFuture<Boolean> requestVoteAsync(String peer, long term) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                if (channelManager == null) {
                    logger.warning("Channel manager not initialized for RequestVote to " + peer);
                    return false;
                }

                // Create gRPC stub
                io.grpc.Channel channel = channelManager.getChannel(peer);
                RaftConsensusGrpc.RaftConsensusBlockingStub stub =
                    RaftConsensusGrpc.newBlockingStub(channel);

                // Build request
                com.keychain.grpc.api.RequestVoteRequest grpcRequest = com.keychain.grpc.api.RequestVoteRequest.newBuilder()
                        .setTerm(term)
                        .setCandidateId(nodeId)
                        .setLastLogIndex(log.getLastIndex())
                        .setLastLogTerm(log.getLastTerm())
                        .build();

                // Send RPC with timeout
                com.keychain.grpc.api.RequestVoteResponse grpcResponse = stub
                        .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS)
                        .requestVote(grpcRequest);

                logger.fine("RequestVote response from " + peer + ": " +
                        (grpcResponse.getVoteGranted() ? "GRANTED" : "DENIED"));

                return grpcResponse.getVoteGranted();
            } catch (io.grpc.StatusRuntimeException e) {
                logger.log(Level.WARNING, "RequestVote RPC failed for " + peer + ": " + e.getStatus(), e);
                return false;
            } catch (Exception e) {
                logger.log(Level.WARNING, "Failed to request vote from " + peer, e);
                return false;
            }
        }, executor);
    }

    // ==================== Listeners & State Changes ====================

    public interface StateChangeListener {
        void onRoleChange(RaftRole newRole);
        void onApply(String operationType, byte[] data);
    }

    public void addListener(StateChangeListener listener) {
        listeners.add(listener);
    }

    public void removeListener(StateChangeListener listener) {
        listeners.remove(listener);
    }

    private void notifyListeners(RaftRole role) {
        for (StateChangeListener listener : listeners) {
            listener.onRoleChange(role);
        }
    }

    private void notifyListeners(String operationType, byte[] data) {
        for (StateChangeListener listener : listeners) {
            listener.onApply(operationType, data);
        }
    }

    // ==================== Accessors ====================

    public String getNodeId() {
        return nodeId;
    }

    public RaftRole getRole() {
        return role;
    }

    public String getLeaderId() {
        return leaderId;
    }

    public long getCurrentTerm() {
        return state.getCurrentTerm();
    }

    public String getVotedFor() {
        return state.getVotedFor();
    }

    public long getCommitIndex() {
        return commitIndex;
    }

    public long getLastApplied() {
        return lastApplied;
    }

    public RaftLog getLog() {
        return log;
    }

    /**
     * Set the channel manager for RPC communication.
     * Must be called before RPC operations start.
     */
    public void setChannelManager(RaftChannelManager manager) {
        this.channelManager = manager;
        logger.info(nodeId + " channel manager initialized");
    }

    /**
     * Register node addresses for channel manager.
     * Call this before starting Raft operations.
     */
    public void registerRemoteNode(String nodeId, String host, int port) {
        if (channelManager != null) {
            channelManager.registerNode(nodeId, host, port);
        }
    }

    public void shutdown() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // Shutdown channel manager
        if (channelManager != null) {
            channelManager.shutdown();
        }

        logger.info(nodeId + " Raft node stopped");
    }

    @Override
    public String toString() {
        return "RaftNode{" +
                "nodeId='" + nodeId + '\'' +
                ", role=" + role +
                ", currentTerm=" + state.getCurrentTerm() +
                ", leaderId='" + leaderId + '\'' +
                ", logSize=" + log.size() +
                '}';
    }

    // ==================== RPC Message Classes ====================

    public static class RequestVoteRequest {
        public long term;
        public String candidateId;
        public long lastLogIndex;
        public long lastLogTerm;

        public RequestVoteRequest(long term, String candidateId, long lastLogIndex, long lastLogTerm) {
            this.term = term;
            this.candidateId = candidateId;
            this.lastLogIndex = lastLogIndex;
            this.lastLogTerm = lastLogTerm;
        }
    }

    public static class RequestVoteResponse {
        public long term;
        public boolean voteGranted;

        public RequestVoteResponse(long term, boolean voteGranted) {
            this.term = term;
            this.voteGranted = voteGranted;
        }
    }

    public static class AppendEntriesRequest {
        public long term;
        public String leaderId;
        public long prevLogIndex;
        public long prevLogTerm;
        public List<RaftLog.LogEntry> entries;
        public long leaderCommit;

        public AppendEntriesRequest(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                                   List<RaftLog.LogEntry> entries, long leaderCommit) {
            this.term = term;
            this.leaderId = leaderId;
            this.prevLogIndex = prevLogIndex;
            this.prevLogTerm = prevLogTerm;
            this.entries = entries;
            this.leaderCommit = leaderCommit;
        }
    }

    public static class AppendEntriesResponse {
        public long term;
        public boolean success;
        public long lastLogIndex;
        public String error;

        public AppendEntriesResponse(long term, boolean success, long lastLogIndex, String error) {
            this.term = term;
            this.success = success;
            this.lastLogIndex = lastLogIndex;
            this.error = error;
        }
    }
}
