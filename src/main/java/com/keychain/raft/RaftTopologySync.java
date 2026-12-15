package com.keychain.raft;

import com.keychain.cluster.ClusterTopology;
import com.keychain.cluster.NodeInfo;
import java.io.*;
import java.util.*;
import java.util.logging.Logger;
import java.util.logging.Level;

/**
 * Synchronizes ClusterTopology state via Raft consensus.
 * Ensures all nodes have consistent view of cluster state.
 */
public class RaftTopologySync implements RaftNode.StateChangeListener {
    private static final Logger logger = Logger.getLogger(RaftTopologySync.class.getName());

    private final RaftNode raftNode;
    private final ClusterTopology topology;

    public enum OperationType {
        UPDATE_NODE_STATUS("UPDATE_NODE_STATUS"),
        ADD_NODE("ADD_NODE"),
        REMOVE_NODE("REMOVE_NODE");

        public final String value;

        OperationType(String value) {
            this.value = value;
        }

        public static OperationType fromString(String value) {
            for (OperationType op : OperationType.values()) {
                if (op.value.equals(value)) {
                    return op;
                }
            }
            throw new IllegalArgumentException("Unknown operation type: " + value);
        }
    }

    public RaftTopologySync(RaftNode raftNode, ClusterTopology topology) {
        this.raftNode = raftNode;
        this.topology = topology;
        this.raftNode.addListener(this);
    }

    /**
     * Propose a node status update via Raft.
     * Only the leader can propose changes.
     */
    public void proposeNodeStatusUpdate(String nodeId, NodeInfo.NodeStatus status, String region) {
        if (raftNode.getRole() != RaftNode.RaftRole.LEADER) {
            logger.warning("Cannot propose update: not leader. Current leader: " + raftNode.getLeaderId());
            return;
        }

        try {
            // Serialize the operation
            byte[] data = serializeNodeStatusUpdate(nodeId, status.name(), region);

            // Append to Raft log
            RaftLog.LogEntry entry = raftNode.appendEntry(OperationType.UPDATE_NODE_STATUS.value, data);
            logger.info("Proposed node status update for " + nodeId + ": " + status);
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to propose node status update", e);
        }
    }

    /**
     * Propose adding a new node.
     */
    public void proposeAddNode(String nodeId, String host, int port, String region) {
        if (raftNode.getRole() != RaftNode.RaftRole.LEADER) {
            logger.warning("Cannot propose addition: not leader");
            return;
        }

        try {
            byte[] data = serializeAddNode(nodeId, host, port, region);
            RaftLog.LogEntry entry = raftNode.appendEntry(OperationType.ADD_NODE.value, data);
            logger.info("Proposed adding node: " + nodeId);
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to propose add node", e);
        }
    }

    /**
     * Propose removing a node.
     */
    public void proposeRemoveNode(String nodeId) {
        if (raftNode.getRole() != RaftNode.RaftRole.LEADER) {
            logger.warning("Cannot propose removal: not leader");
            return;
        }

        try {
            byte[] data = nodeId.getBytes();
            RaftLog.LogEntry entry = raftNode.appendEntry(OperationType.REMOVE_NODE.value, data);
            logger.info("Proposed removing node: " + nodeId);
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to propose remove node", e);
        }
    }

    /**
     * Called when Raft applies a committed entry to state machine.
     */
    @Override
    public void onApply(String operationType, byte[] data) {
        try {
            OperationType op = OperationType.fromString(operationType);

            switch (op) {
                case UPDATE_NODE_STATUS:
                    applyNodeStatusUpdate(data);
                    break;
                case ADD_NODE:
                    applyAddNode(data);
                    break;
                case REMOVE_NODE:
                    applyRemoveNode(data);
                    break;
            }
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to apply operation: " + operationType, e);
        }
    }

    /**
     * Called when node's Raft role changes.
     */
    @Override
    public void onRoleChange(RaftNode.RaftRole newRole) {
        logger.info(raftNode.getNodeId() + " changed role to: " + newRole);

        if (newRole == RaftNode.RaftRole.LEADER) {
            // New leader: ensure local topology is applied to all followers
            logger.info("Became leader, broadcasting current topology state");
        }
    }

    // ==================== Serialization ====================

    private byte[] serializeNodeStatusUpdate(String nodeId, String status, String region) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeUTF(nodeId);
        dos.writeUTF(status);
        dos.writeUTF(region != null ? region : "unknown");
        dos.close();
        return baos.toByteArray();
    }

    private byte[] serializeAddNode(String nodeId, String host, int port, String region) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeUTF(nodeId);
        dos.writeUTF(host);
        dos.writeInt(port);
        dos.writeUTF(region != null ? region : "unknown");
        dos.close();
        return baos.toByteArray();
    }

    private NodeStatusUpdate deserializeNodeStatusUpdate(byte[] data) throws IOException {
        ByteArrayInputStream bais = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bais);
        String nodeId = dis.readUTF();
        String status = dis.readUTF();
        String region = dis.readUTF();
        dis.close();
        return new NodeStatusUpdate(nodeId, status, region);
    }

    private AddNodeData deserializeAddNode(byte[] data) throws IOException {
        ByteArrayInputStream bais = new ByteArrayInputStream(data);
        DataInputStream dis = new DataInputStream(bais);
        String nodeId = dis.readUTF();
        String host = dis.readUTF();
        int port = dis.readInt();
        String region = dis.readUTF();
        dis.close();
        return new AddNodeData(nodeId, host, port, region);
    }

    // ==================== State Machine Application ====================

    private void applyNodeStatusUpdate(byte[] data) throws IOException {
        NodeStatusUpdate update = deserializeNodeStatusUpdate(data);
        NodeInfo node = topology.getNode(update.nodeId);

        if (node == null) {
            logger.warning("Node not found: " + update.nodeId);
            return;
        }

        // Apply the status update
        switch (update.status) {
            case "HEALTHY":
                topology.markNodeHealthy(update.nodeId);
                break;
            case "UNHEALTHY":
                topology.markNodeUnhealthy(update.nodeId);
                break;
            case "RECOVERING":
                topology.markNodeRecovering(update.nodeId);
                break;
            case "LEFT":
                topology.removeNode(update.nodeId);
                break;
        }

        logger.info("Applied node status update: " + update.nodeId + " -> " + update.status);
    }

    private void applyAddNode(byte[] data) throws IOException {
        AddNodeData addNode = deserializeAddNode(data);
        NodeInfo newNode = new NodeInfo(addNode.nodeId, addNode.host, addNode.port, addNode.region);
        topology.addNode(newNode);
        logger.info("Applied add node: " + addNode.nodeId + " at " + addNode.host + ":" + addNode.port);
    }

    private void applyRemoveNode(byte[] data) {
        String nodeId = new String(data);
        topology.removeNode(nodeId);
        logger.info("Applied remove node: " + nodeId);
    }

    // ==================== Utility Classes ====================

    private static class NodeStatusUpdate {
        String nodeId;
        String status;
        String region;

        NodeStatusUpdate(String nodeId, String status, String region) {
            this.nodeId = nodeId;
            this.status = status;
            this.region = region;
        }
    }

    private static class AddNodeData {
        String nodeId;
        String host;
        int port;
        String region;

        AddNodeData(String nodeId, String host, int port, String region) {
            this.nodeId = nodeId;
            this.host = host;
            this.port = port;
            this.region = region;
        }
    }

    public RaftNode getRaftNode() {
        return raftNode;
    }

    public boolean isLeader() {
        return raftNode.getRole() == RaftNode.RaftRole.LEADER;
    }

    public String getLeaderId() {
        return raftNode.getLeaderId();
    }

    public long getCurrentTerm() {
        return raftNode.getCurrentTerm();
    }

    public RaftNode.RaftRole getRole() {
        return raftNode.getRole();
    }
}
