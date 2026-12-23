package hashing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConsistentHashRingTest {
    private static final int KEYS = 50_000;

    private static ConsistentHashRing ring(int virtualNodes, String... nodes) {
        ConsistentHashRing ring = new ConsistentHashRing(virtualNodes);
        for (String node : nodes) {
            ring.addNode(node);
        }
        return ring;
    }

    private static ConsistentHashRing ringOfSize(int nodeCount) {
        ConsistentHashRing ring = new ConsistentHashRing(150);
        for (int i = 1; i <= nodeCount; i++) {
            ring.addNode("node-" + i);
        }
        return ring;
    }

    private static String owner(ConsistentHashRing ring, String key) {
        return ring.getNodesForKey(key, 1).get(0);
    }

    /** Fraction of keys that have a different owner in the two rings. */
    private static double difference(ConsistentHashRing a, ConsistentHashRing b) {
        int different = 0;
        for (int i = 0; i < KEYS; i++) {
            if (!owner(a, "key_" + i).equals(owner(b, "key_" + i))) {
                different++;
            }
        }
        return (double) different / KEYS;
    }

    @Test
    void ownershipDoesNotDependOnJoinOrder() {
        // Enough virtual nodes to fill a small hash space, so that collisions would matter
        assertEquals(0.0, difference(ring(150, "node-1", "node-2", "node-3"), ring(150, "node-3", "node-1", "node-2")));
    }

    @Test
    void keysAreSpreadEvenly() {
        ConsistentHashRing ring = ringOfSize(3);
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < KEYS; i++) {
            counts.merge(owner(ring, "key_" + i), 1, Integer::sum);
        }
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            double share = (double) entry.getValue() / KEYS;
            assertTrue(share > 0.25 && share < 0.42, entry.getKey() + " owns " + share);
        }
        assertEquals(3, counts.size());
    }

    @Test
    void addingANodeMovesAboutOneNthOfTheKeys() {
        double from3to4 = difference(ringOfSize(3), ringOfSize(4));
        double from20to21 = difference(ringOfSize(20), ringOfSize(21));
        System.out.printf("Keys moved: 3->4 nodes %.1f%%, 20->21 nodes %.1f%%%n", from3to4 * 100, from20to21 * 100);
        assertTrue(from3to4 < 0.32, "moved " + from3to4);    // ideal 0.25
        assertTrue(from20to21 < 0.07, "moved " + from20to21); // ideal 0.048
    }

    @Test
    void addingANodeOnlyMovesKeysToTheNewNode() {
        ConsistentHashRing before = ringOfSize(3);
        ConsistentHashRing after = ringOfSize(4);
        for (int i = 0; i < KEYS; i++) {
            String newOwner = owner(after, "key_" + i);
            if (!newOwner.equals("node-4")) {
                assertEquals(owner(before, "key_" + i), newOwner);
            }
        }
    }

    @Test
    void replicasAreDifferentNodesStartingWithTheOwner() {
        ConsistentHashRing ring = ringOfSize(5);
        for (int i = 0; i < 1000; i++) {
            List<String> replicas = ring.getNodesForKey("key_" + i, 3);
            assertEquals(3, new HashSet<>(replicas).size());
            assertEquals(owner(ring, "key_" + i), replicas.get(0));
        }
    }

    @Test
    void returnsFewerReplicasIfThereAreNotEnoughNodes() {
        assertEquals(2, ringOfSize(2).getNodesForKey("key", 3).size());
        assertEquals(List.of(), new ConsistentHashRing(10).getNodesForKey("key", 3));
    }

    @Test
    void rejectsInvalidVirtualNodeCount() {
        assertThrows(IllegalArgumentException.class, () -> new ConsistentHashRing(0));
    }
}
