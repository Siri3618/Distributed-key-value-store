package hashing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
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

    /** Fraction of keys that have a different owner in the two rings. */
    private static double difference(ConsistentHashRing a, ConsistentHashRing b) {
        int different = 0;
        for (int i = 0; i < KEYS; i++) {
            if (!a.getNodeForKey("key_" + i).equals(b.getNodeForKey("key_" + i))) {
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
    void ownershipIsRestoredAfterANodeLeavesAndRejoins() {
        ConsistentHashRing ring = ringOfSize(3);
        ring.removeNode("node-1");
        ring.addNode("node-1");
        assertEquals(0.0, difference(ringOfSize(3), ring));
    }

    @Test
    void removingANodeOnlyMovesThatNodesKeys() {
        ConsistentHashRing before = ringOfSize(3);
        ConsistentHashRing after = ringOfSize(3);
        after.removeNode("node-2");
        for (int i = 0; i < KEYS; i++) {
            String oldOwner = before.getNodeForKey("key_" + i);
            if (!oldOwner.equals("node-2")) {
                assertEquals(oldOwner, after.getNodeForKey("key_" + i));
            }
        }
    }

    @Test
    void keysAreSpreadEvenly() {
        ConsistentHashRing ring = ringOfSize(3);
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < KEYS; i++) {
            counts.merge(ring.getNodeForKey("key_" + i), 1, Integer::sum);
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
    void changingVirtualNodesKeepsMembership() {
        ConsistentHashRing ring = ringOfSize(3);
        ring.removeNode("node-3");
        ring.setVirtualNodes(10);
        assertEquals(20, ring.getRingSize());
        assertEquals(0.0, difference(ring(10, "node-1", "node-2"), ring));
    }

    @Test
    void rejectsInvalidVirtualNodeCounts() {
        ConsistentHashRing ring = ringOfSize(1);
        assertThrows(IllegalArgumentException.class, () -> ring.setVirtualNodes(0));
        assertThrows(IllegalArgumentException.class, () -> ring.setVirtualNodes(-5));
        assertThrows(IllegalArgumentException.class, () -> ring.setVirtualNodes(Integer.MAX_VALUE));
        assertEquals(150, ring.getRingSize());
    }

    @Test
    void emptyRingHasNoOwner() {
        assertNull(new ConsistentHashRing(10).getNodeForKey("key"));
    }
}
