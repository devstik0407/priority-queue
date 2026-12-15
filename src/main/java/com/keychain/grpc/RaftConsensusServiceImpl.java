package com.keychain.grpc;

import com.keychain.grpc.api.*;
import com.keychain.raft.RaftNode;
import com.keychain.raft.RaftLog;
import io.grpc.stub.StreamObserver;
import java.util.logging.Logger;
import java.util.logging.Level;

/**
 * gRPC service implementation for Raft consensus protocol.
 * Handles RequestVote, AppendEntries, and other Raft RPCs.
 */
public class RaftConsensusServiceImpl extends RaftConsensusGrpc.RaftConsensusImplBase {
    private static final Logger logger = Logger.getLogger(RaftConsensusServiceImpl.class.getName());

    private final RaftNode raftNode;

    public RaftConsensusServiceImpl(RaftNode raftNode) {
        this.raftNode = raftNode;
    }

    /**
     * Handle RequestVote RPC from candidates.
     */
    @Override
    public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responseObserver) {
        try {
            logger.fine("Received RequestVote from " + request.getCandidateId() +
                    " for term " + request.getTerm());

            // Convert proto message to internal format
            RaftNode.RequestVoteRequest internalRequest = new RaftNode.RequestVoteRequest(
                    request.getTerm(),
                    request.getCandidateId(),
                    request.getLastLogIndex(),
                    request.getLastLogTerm()
            );

            // Handle the request
            RaftNode.RequestVoteResponse internalResponse = raftNode.handleRequestVote(internalRequest);

            // Convert back to proto message
            RequestVoteResponse response = RequestVoteResponse.newBuilder()
                    .setTerm(internalResponse.term)
                    .setVoteGranted(internalResponse.voteGranted)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

            logger.fine("Sent RequestVote response: " + (internalResponse.voteGranted ? "GRANTED" : "DENIED"));
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error handling RequestVote", e);
            responseObserver.onError(e);
        }
    }

    /**
     * Handle AppendEntries RPC from leader.
     */
    @Override
    public void appendEntries(AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> responseObserver) {
        try {
            logger.fine("Received AppendEntries from " + request.getLeaderId() +
                    " with " + request.getEntriesList().size() + " entries");

            // Convert proto log entries to internal format
            java.util.List<RaftLog.LogEntry> entries = new java.util.ArrayList<>();
            for (com.keychain.grpc.api.LogEntry protoEntry : request.getEntriesList()) {
                entries.add(new RaftLog.LogEntry(
                        protoEntry.getTerm(),
                        protoEntry.getIndex(),
                        protoEntry.getOperationType(),
                        protoEntry.getData().toByteArray(),
                        protoEntry.getTimestamp()
                ));
            }

            // Convert proto message to internal format
            RaftNode.AppendEntriesRequest internalRequest = new RaftNode.AppendEntriesRequest(
                    request.getTerm(),
                    request.getLeaderId(),
                    request.getPrevLogIndex(),
                    request.getPrevLogTerm(),
                    entries,
                    request.getLeaderCommit()
            );

            // Handle the request
            RaftNode.AppendEntriesResponse internalResponse = raftNode.handleAppendEntries(internalRequest);

            // Convert back to proto message
            AppendEntriesResponse response = AppendEntriesResponse.newBuilder()
                    .setTerm(internalResponse.term)
                    .setSuccess(internalResponse.success)
                    .setLastLogIndex(internalResponse.lastLogIndex)
                    .setError(internalResponse.error)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

            logger.fine("Sent AppendEntries response: " + (internalResponse.success ? "SUCCESS" : "FAILED"));
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error handling AppendEntries", e);
            responseObserver.onError(e);
        }
    }

    /**
     * Handle InstallSnapshot RPC from leader (for log catchup).
     */
    @Override
    public void installSnapshot(InstallSnapshotRequest request, StreamObserver<InstallSnapshotResponse> responseObserver) {
        try {
            logger.info("Received snapshot chunk from " + request.getLeaderId() +
                    " (offset: " + request.getOffset() + ", done: " + request.getDone() + ")");

            // TODO: Implement snapshot installation
            // For now, return success
            InstallSnapshotResponse response = InstallSnapshotResponse.newBuilder()
                    .setTerm(raftNode.getCurrentTerm())
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error handling InstallSnapshot", e);
            responseObserver.onError(e);
        }
    }

    /**
     * Handle GetState query to retrieve current cluster state.
     */
    @Override
    public void getState(GetStateRequest request, StreamObserver<GetStateResponse> responseObserver) {
        try {
            logger.fine("Received GetState from " + request.getRequestingNode());

            // Build cluster nodes info
            java.util.List<com.keychain.grpc.api.ClusterNode> clusterNodes = new java.util.ArrayList<>();
            // Note: topology not passed to this service, so we can't populate this
            // In production, inject topology or maintain locally

            // Build response
            GetStateResponse response = GetStateResponse.newBuilder()
                    .setCurrentTerm(raftNode.getCurrentTerm())
                    .setVotedFor(raftNode.getLog().getLastIndex() > 0 ? "unknown" : "")
                    .setCommitIndex(raftNode.getCommitIndex())
                    .setLastApplied(raftNode.getLastApplied())
                    .setRole(raftNode.getRole().name())
                    .setLeaderId(raftNode.getLeaderId() != null ? raftNode.getLeaderId() : "")
                    .addAllClusterNodes(clusterNodes)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

            logger.fine("Sent GetState response");
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error handling GetState", e);
            responseObserver.onError(e);
        }
    }
}
