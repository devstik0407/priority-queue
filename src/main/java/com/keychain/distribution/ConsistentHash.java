package com.keychain.distribution;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

/**
 * Implements consistent hashing for distributed queue routing.
 * Minimizes data redistribution when nodes are added/removed.
 */
public class ConsistentHash<T> {
    private static final int DEFAULT_VIRTUAL_NODES = 160;
    private final int virtualNodeCount;
    private final TreeMap<Long, T> ring;
    private final Map<T, List<Long>> nodeToHashes;

    public ConsistentHash() {
        this(DEFAULT_VIRTUAL_NODES);
    }

    public ConsistentHash(int virtualNodeCount) {
        this.virtualNodeCount = virtualNodeCount;
        this.ring = new TreeMap<>();
        this.nodeToHashes = new HashMap<>();
    }

    /**
     * Add a node to the ring.
     */
    public void addNode(T node) {
        List<Long> hashes = new ArrayList<>();

        for (int i = 0; i < virtualNodeCount; i++) {
            long hash = hash(node.toString() + ":" + i);
            ring.put(hash, node);
            hashes.add(hash);
        }

        nodeToHashes.put(node, hashes);
    }

    /**
     * Remove a node from the ring.
     */
    public void removeNode(T node) {
        List<Long> hashes = nodeToHashes.remove(node);
        if (hashes != null) {
            for (long hash : hashes) {
                ring.remove(hash);
            }
        }
    }

    /**
     * Get the node responsible for a key.
     */
    public T getNode(String key) {
        if (ring.isEmpty()) {
            return null;
        }

        long hash = hash(key);

        // Find the first node with hash >= our key hash
        Map.Entry<Long, T> entry = ring.ceilingEntry(hash);

        // If no entry found, wrap around to the beginning
        if (entry == null) {
            entry = ring.firstEntry();
        }

        return entry.getValue();
    }

    /**
     * Get N replicas for a key (for replication).
     */
    public List<T> getNodes(String key, int replicaCount) {
        if (ring.isEmpty()) {
            return Collections.emptyList();
        }

        List<T> result = new ArrayList<>();
        Set<T> uniqueNodes = new LinkedHashSet<>();

        long hash = hash(key);

        // Find the starting position
        Map.Entry<Long, T> entry = ring.ceilingEntry(hash);
        if (entry == null) {
            entry = ring.firstEntry();
        }

        // Traverse the ring and collect unique nodes
        boolean wraparound = false;
        Map.Entry<Long, T> current = entry;

        while (uniqueNodes.size() < replicaCount && (current != null || !wraparound)) {
            if (current == null) {
                // Wrap around to the beginning
                wraparound = true;
                current = ring.firstEntry();
            }

            if (current != null) {
                uniqueNodes.add(current.getValue());
                current = ring.higherEntry(current.getKey());
            }

            // Prevent infinite loop
            if (wraparound && current != null && current.getKey() >= hash) {
                break;
            }
        }

        result.addAll(uniqueNodes);
        return result.subList(0, Math.min(replicaCount, result.size()));
    }

    /**
     * Get all nodes in the ring (in hash order).
     */
    public Set<T> getAllNodes() {
        return new LinkedHashSet<>(ring.values());
    }

    /**
     * Get the number of nodes in the ring.
     */
    public int getNodeCount() {
        return nodeToHashes.size();
    }

    /**
     * Check if the ring is empty.
     */
    public boolean isEmpty() {
        return ring.isEmpty();
    }

    /**
     * Get the number of keys assigned to a node (approximate).
     */
    public int getNodeLoadEstimate(T node) {
        List<Long> hashes = nodeToHashes.get(node);
        if (hashes == null) {
            return 0;
        }
        return hashes.size();
    }

    /**
     * Get all nodes and their approximate key load.
     */
    public Map<T, Integer> getLoadDistribution() {
        Map<T, Integer> load = new HashMap<>();
        for (T node : getAllNodes()) {
            load.put(node, getNodeLoadEstimate(node));
        }
        return load;
    }

    /**
     * Hash function using MD5 for uniform distribution.
     */
    private long hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(key.getBytes());

            // Convert first 8 bytes to long
            long hash = 0;
            for (int i = 0; i < 8; i++) {
                hash = (hash << 8) | (digest[i] & 0xFF);
            }

            // Return absolute value to ensure positive hash
            return Math.abs(hash);
        } catch (NoSuchAlgorithmException e) {
            // Fallback to Java's hashCode if MD5 is unavailable
            return Math.abs((long) key.hashCode());
        }
    }

    /**
     * Get ring statistics for debugging.
     */
    public String getStats() {
        StringBuilder sb = new StringBuilder();
        sb.append("ConsistentHash{");
        sb.append("nodes=").append(getNodeCount());
        sb.append(", virtualNodes=").append(virtualNodeCount);
        sb.append(", ringSize=").append(ring.size());

        Map<T, Integer> load = getLoadDistribution();
        if (!load.isEmpty()) {
            sb.append(", load={");
            int count = 0;
            for (Map.Entry<T, Integer> entry : load.entrySet()) {
                if (count > 0) sb.append(", ");
                sb.append(entry.getKey()).append("=").append(entry.getValue());
                count++;
            }
            sb.append("}");
        }

        sb.append("}");
        return sb.toString();
    }

    @Override
    public String toString() {
        return getStats();
    }
}
