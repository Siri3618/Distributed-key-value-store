package hashing;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * ConsistentHashRing maps keys to nodes on a 64-bit hash ring.
 *
 * 1. Minimal Key Remapping: with modulo hashing (hash % N), changing N moves almost every key.
 *    On a ring, adding a node to an N-node cluster moves only about 1/(N+1) of the keys.
 * 2. Virtual Nodes (vnodes): each physical node is placed at many positions, which evens out the
 *    share of keys each node owns.
 * 3. Determinism: every server builds its own ring, so they only agree on who owns a key if the ring
 *    depends on nothing but the member names and the vnode count. The ring is therefore rebuilt from
 *    the sorted member set on every change, never edited in place. Join order cannot influence it,
 *    even if two vnodes hash to the same position.
 *
 * Lookups read an immutable snapshot without locking. Membership changes are rare and synchronized.
 */
public class ConsistentHashRing {
    private final TreeSet<String> members = new TreeSet<>();
    private final int virtualNodes;
    private volatile TreeMap<Long, String> ring = new TreeMap<>(); // never modified once published

    public ConsistentHashRing(int virtualNodes) {
        if (virtualNodes < 1) {
            throw new IllegalArgumentException("virtual nodes must be at least 1");
        }
        this.virtualNodes = virtualNodes;
    }

    /**
     * 64-bit FNV-1a followed by the MurmurHash3 finalizer. FNV alone mixes the last characters poorly,
     * so similar names ("node-1#1", "node-1#2") would land close together on the ring.
     */
    static long hash(String key) {
        long hash = 0xcbf29ce484222325L;
        for (byte b : key.getBytes(StandardCharsets.UTF_8)) {
            hash ^= (b & 0xff);
            hash *= 0x100000001b3L;
        }
        hash ^= hash >>> 33;
        hash *= 0xff51afd7ed558ccdL;
        hash ^= hash >>> 33;
        hash *= 0xc4ceb9fe1a85ec53L;
        hash ^= hash >>> 33;
        return hash;
    }

    /**
     * Adds a physical node. Adding a node that is already present has no effect.
     */
    public synchronized void addNode(String node) {
        if (members.add(node)) {
            rebuild();
        }
    }

    private void rebuild() {
        TreeMap<Long, String> next = new TreeMap<>();
        for (String node : members) {
            for (int i = 0; i < virtualNodes; i++) {
                next.putIfAbsent(hash(node + "#" + i), node); // on a collision the lowest name wins
            }
        }
        ring = next;
    }

    /**
     * Returns the nodes that store a key: the first `count` different nodes at or after the key's position,
     * wrapping around at the end. Returns fewer if the ring has fewer nodes.
     */
    public List<String> getNodesForKey(String key, int count) {
        TreeMap<Long, String> snapshot = ring;
        Set<String> nodes = new LinkedHashSet<>();
        long position = hash(key);
        collect(snapshot.tailMap(position, true), count, nodes);
        collect(snapshot.headMap(position, false), count, nodes);
        return new ArrayList<>(nodes);
    }

    private static void collect(Map<Long, String> range, int count, Set<String> nodes) {
        for (String node : range.values()) {
            if (nodes.size() == count) return;
            nodes.add(node); // no effect if another virtual node of the same node was already found
        }
    }
}
