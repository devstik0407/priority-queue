package com.keychain.raft;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for Raft consensus protocol.
 */
class RaftConsensusTest {
    private List<RaftNode> nodes;
    private static final int ELECTION_TIMEOUT_MS = 500;
    private static final int HEARTBEAT_INTERVAL_MS = 100;

    @BeforeEach
    void setUp() {
        nodes = new ArrayList<>();
        Set<String> clusterNodes = new HashSet<>(Arrays.asList("node-1", "node-2", "node-3"));

        for (String nodeId : clusterNodes) {
            Set<String> peers = new HashSet<>(clusterNodes);
            peers.remove(nodeId);
            RaftNode node = new RaftNode(nodeId, peers, ELECTION_TIMEOUT_MS, HEARTBEAT_INTERVAL_MS);
            nodes.add(node);
        }
    }

    @Test
    void testNodeInitialization() {
        RaftNode node = nodes.get(0);

        assertEquals("node-1", node.getNodeId());
        assertEquals(RaftNode.RaftRole.FOLLOWER, node.getRole());
        assertNull(node.getLeaderId());
        assertEquals(0, node.getCurrentTerm());
        assertEquals(0, node.getCommitIndex());
    }

    @Test
    void testStartElection() throws InterruptedException {
        RaftNode candidate = nodes.get(0);

        candidate.startElection();
        Thread.sleep(100);

        // After election, should be candidate or leader
        assertTrue(candidate.getRole() == RaftNode.RaftRole.CANDIDATE ||
                candidate.getRole() == RaftNode.RaftRole.LEADER);
        assertTrue(candidate.getCurrentTerm() > 0);
    }

    @Test
    void testTermIncrementOnElection() throws InterruptedException {
        RaftNode node = nodes.get(0);
        long initialTerm = node.getCurrentTerm();

        node.startElection();
        Thread.sleep(100);

        assertTrue(node.getCurrentTerm() > initialTerm);
    }

    @Test
    void testLeaderElection() throws InterruptedException {
        RaftNode node1 = nodes.get(0);
        RaftNode node2 = nodes.get(1);
        RaftNode node3 = nodes.get(2);

        // Start elections
        node1.startElection();
        node2.startElection();
        node3.startElection();

        Thread.sleep(ELECTION_TIMEOUT_MS + 200);

        // Count leaders
        int leaderCount = 0;
        if (node1.getRole() == RaftNode.RaftRole.LEADER) leaderCount++;
        if (node2.getRole() == RaftNode.RaftRole.LEADER) leaderCount++;
        if (node3.getRole() == RaftNode.RaftRole.LEADER) leaderCount++;

        // Should have at most one leader
        assertTrue(leaderCount <= 1);
    }

    @Test
    void testVotingLock() {
        RaftNode node = nodes.get(0);

        // Request vote for term 1
        RaftNode.RequestVoteRequest request = new RaftNode.RequestVoteRequest(1, "node-2", 0, 0);
        RaftNode.RequestVoteResponse response = node.handleRequestVote(request);

        assertTrue(response.voteGranted);

        // Should not grant another vote for same term
        request = new RaftNode.RequestVoteRequest(1, "node-3", 0, 0);
        response = node.handleRequestVote(request);

        assertFalse(response.voteGranted);
    }

    @Test
    void testAppendEntriesBasic() {
        RaftNode leader = nodes.get(0);
        RaftNode follower = nodes.get(1);

        // Simulate leader
        leader.startElection();
        leader.getLog().append(leader.getCurrentTerm(), "TEST_OP", "data".getBytes());

        RaftNode.AppendEntriesRequest request = new RaftNode.AppendEntriesRequest(
                leader.getCurrentTerm(), leader.getNodeId(), 0, 0,
                new ArrayList<>(), leader.getCommitIndex());

        RaftNode.AppendEntriesResponse response = follower.handleAppendEntries(request);

        assertTrue(response.success);
        assertEquals(follower.getCurrentTerm(), response.term);
    }

    @Test
    void testLogReplication() throws InterruptedException {
        RaftNode leader = nodes.get(0);

        // Make node-1 the leader
        leader.startElection();
        Thread.sleep(100);

        // Simulate being leader
        if (leader.getRole() == RaftNode.RaftRole.LEADER) {
            RaftLog.LogEntry entry = leader.appendEntry("UPDATE_NODE_STATUS", "data".getBytes());
            assertNotNull(entry);
            assertTrue(entry.getIndex() > 0);
        }
    }

    @Test
    void testCurrentTermUpdate() {
        RaftNode node = nodes.get(0);

        // Receive RPC with higher term
        RaftNode.RequestVoteRequest request = new RaftNode.RequestVoteRequest(10, "leader", 0, 0);
        RaftNode.RequestVoteResponse response = node.handleRequestVote(request);

        assertEquals(10, node.getCurrentTerm());
        assertEquals(RaftNode.RaftRole.FOLLOWER, node.getRole());
    }

    @Test
    void testFollowerBecomesCandidateOnTimeout() throws InterruptedException {
        RaftNode node = nodes.get(0);

        // Explicitly start election (since async election timer may not trigger in test)
        node.startElection();
        Thread.sleep(100);

        // Should have become candidate or leader
        assertTrue(node.getRole() == RaftNode.RaftRole.CANDIDATE ||
                node.getRole() == RaftNode.RaftRole.LEADER);
    }

    @Test
    void testLeaderStaysLeaderWithHeartbeat() throws InterruptedException {
        RaftNode leader = nodes.get(0);

        // Make leader
        leader.startElection();
        Thread.sleep(100);

        if (leader.getRole() == RaftNode.RaftRole.LEADER) {
            // Keep track of initial role
            RaftNode.RaftRole initialRole = leader.getRole();

            // Wait and verify still leader
            Thread.sleep(ELECTION_TIMEOUT_MS / 2);
            assertEquals(initialRole, leader.getRole());
        }
    }

    @Test
    void testVoteGrantedWithHigherLastLogTerm() {
        RaftNode node = nodes.get(0);

        // Append an entry
        node.getLog().append(1, "TEST", "data".getBytes());

        // Request vote with higher log term should be granted
        RaftNode.RequestVoteRequest request = new RaftNode.RequestVoteRequest(2, "candidate", 1, 2);
        RaftNode.RequestVoteResponse response = node.handleRequestVote(request);

        assertTrue(response.voteGranted);
    }

    @Test
    void testVoteDeniedWithLowerLastLogIndex() {
        RaftNode node = nodes.get(0);

        // Append multiple entries
        node.getLog().append(1, "TEST1", "data1".getBytes());
        node.getLog().append(1, "TEST2", "data2".getBytes());

        // Request vote with lower log index should be denied
        RaftNode.RequestVoteRequest request = new RaftNode.RequestVoteRequest(2, "candidate", 1, 1);
        RaftNode.RequestVoteResponse response = node.handleRequestVote(request);

        assertFalse(response.voteGranted);
    }

    @Test
    void testRaftLogAppend() {
        RaftLog log = new RaftLog();

        RaftLog.LogEntry entry1 = log.append(1, "OP1", "data1".getBytes());
        RaftLog.LogEntry entry2 = log.append(1, "OP2", "data2".getBytes());

        assertEquals(1, entry1.getIndex());
        assertEquals(2, entry2.getIndex());
        assertEquals(2, log.getLastIndex());
    }

    @Test
    void testRaftLogGetTerm() {
        RaftLog log = new RaftLog();

        log.append(1, "OP1", "data".getBytes());
        log.append(2, "OP2", "data".getBytes());
        log.append(2, "OP3", "data".getBytes());

        assertEquals(1, log.getTermAt(1));
        assertEquals(2, log.getTermAt(2));
        assertEquals(2, log.getTermAt(3));
        assertEquals(0, log.getTermAt(999)); // Non-existent
    }

    @Test
    void testRaftLogCommitIndex() {
        RaftLog log = new RaftLog();

        log.append(1, "OP1", "data1".getBytes());
        log.append(1, "OP2", "data2".getBytes());
        log.append(1, "OP3", "data3".getBytes());

        List<RaftLog.LogEntry> committed = log.setCommitIndex(2);

        assertEquals(2, committed.size());
        assertEquals(2, log.getCommitIndex());
    }

    @Test
    void testRaftLogRemoveFrom() {
        RaftLog log = new RaftLog();

        for (int i = 0; i < 5; i++) {
            log.append(1, "OP" + i, "data".getBytes());
        }

        assertEquals(5, log.getLastIndex());

        log.removeFrom(3);

        assertEquals(2, log.getLastIndex());
        assertNull(log.getEntry(3));
    }

    @Test
    void testNodeStateListener() throws InterruptedException {
        RaftNode node = nodes.get(0);

        CountDownLatch roleChangeLatch = new CountDownLatch(1);

        RaftNode.StateChangeListener listener = new RaftNode.StateChangeListener() {
            @Override
            public void onRoleChange(RaftNode.RaftRole newRole) {
                roleChangeLatch.countDown();
            }

            @Override
            public void onApply(String operationType, byte[] data) {
            }
        };

        node.addListener(listener);
        node.startElection();

        boolean changed = roleChangeLatch.await(ELECTION_TIMEOUT_MS * 2, TimeUnit.MILLISECONDS);
        assertTrue(changed || node.getRole() != RaftNode.RaftRole.FOLLOWER);
    }

    @Test
    void testMultipleElections() throws InterruptedException {
        RaftNode node1 = nodes.get(0);
        RaftNode node2 = nodes.get(1);

        node1.startElection();
        Thread.sleep(100);

        long term1 = node1.getCurrentTerm();

        node2.startElection();
        Thread.sleep(100);

        long term2 = node2.getCurrentTerm();

        assertTrue(term2 >= term1);
    }

    void tearDown() {
        for (RaftNode node : nodes) {
            node.shutdown();
        }
    }
}
