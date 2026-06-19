package hashing;

import java.util.TreeMap;

/**
 * ConsistentHashRing implements consistent hashing partition logic on a 360-slot hash ring.
 * 
 * Consistent hashing enables horizontal scaling:
 * 1. Minimal Key Remapping: In standard modulo hashing (hash % N), adding or removing a node
 *    forces almost all keys (N / (N + 1)) to remap to different nodes, causing cache storms
 *    or massive data migration. In consistent hashing, adding a node only remaps a fraction of keys
 *    (approx. 1/N, which is <5% for N >= 20 nodes, or specifically only the keys that fall into
 *    the new node's range on the ring).
 * 2. Virtual Nodes (vnodes): Physical nodes are mapped to multiple virtual locations (e.g., 150)
 *    on the ring. This prevents "hot partitioning" (uneven data/request distribution) by spreading 
 *    the node's presence evenly across the 360-slot hash space.
 */
public class ConsistentHashRing {
    private final TreeMap<Integer, String> ring = new TreeMap<>();
    private final int virtualNodes;
    private static final int HASH_SPACE = 360;

    public ConsistentHashRing(int virtualNodes) {
        this.virtualNodes = virtualNodes;
    }

    /**
     * FNV-1a 32-bit hash implementation mapped into a 360-slot ring.
     */
    private int hash(String key) {
        final int fnvPrime = 16777619;
        int hash = -2128831035;
        for (int i = 0; i < key.length(); i++) {
            hash ^= key.charAt(i);
            hash *= fnvPrime;
        }
        return Math.abs(hash) % HASH_SPACE;
    }

    /**
     * Registers a physical node by placing its virtual nodes on the hash ring.
     */
    public synchronized void addNode(String node) {
        for (int i = 0; i < virtualNodes; i++) {
            String vNodeKey = node + "#" + i;
            int hashSlot = hash(vNodeKey);
            ring.put(hashSlot, node);
        }
    }

    /**
     * Removes a physical node (and all its virtual nodes) from the hash ring.
     */
    public synchronized void removeNode(String node) {
        ring.values().removeIf(value -> value.equals(node));
    }

    /**
     * Determines which physical node is responsible for a given key.
     */
    public synchronized String getNodeForKey(String key) {
        if (ring.isEmpty()) {
            return null;
        }
        int hashSlot = hash(key);
        // Find the first slot >= hashSlot
        Integer targetSlot = ring.ceilingKey(hashSlot);
        if (targetSlot == null) {
            // Wrap around to the beginning of the circle
            targetSlot = ring.firstKey();
        }
        return ring.get(targetSlot);
    }

    public synchronized int getRingSize() {
        return ring.size();
    }

    public synchronized TreeMap<Integer, String> getRawRing() {
        return new TreeMap<>(ring);
    }
}
