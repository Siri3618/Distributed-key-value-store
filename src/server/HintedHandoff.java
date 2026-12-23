package server;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;

/**
 * Hinted handoff: remembers writes that a replica missed, and delivers them once it is reachable again.
 *
 * Only the newest version per key is kept, so the memory used depends on the number of different keys
 * written during the outage, not on the number of writes.
 *
 * Hints are kept in memory and limited in number, so they can be lost. That never loses an acknowledged
 * write, because W replicas already have it. The replica then stays behind until read repair fixes the key.
 */
class HintedHandoff {
    static final int MAX_HINTS_PER_PEER = 100_000;
    private static final long DELIVERY_INTERVAL_MS = 1000;

    private final Map<String, ReplicaClient> peers;
    private final Predicate<String> isAlive;
    private final Map<String, Map<String, VersionedValue>> hints = new HashMap<>(); // peer -> key -> value
    private volatile boolean running = true;

    HintedHandoff(Map<String, ReplicaClient> peers, Predicate<String> isAlive) {
        this.peers = peers;
        this.isAlive = isAlive;
        for (String peerId : peers.keySet()) {
            hints.put(peerId, new ConcurrentHashMap<>());
        }
    }

    void store(String peerId, String key, VersionedValue value) {
        Map<String, VersionedValue> missed = hints.get(peerId);
        if (missed.size() < MAX_HINTS_PER_PEER || missed.containsKey(key)) {
            missed.merge(key, value, VersionedValue::newest);
        }
    }

    int pendingFor(String peerId) {
        return hints.get(peerId).size();
    }

    /** Starts one delivery thread per peer, so that a slow peer does not delay the others. */
    void start() {
        for (String peerId : peers.keySet()) {
            Thread.ofVirtual().name("HintedHandoff-" + peerId).start(() -> {
                while (running) {
                    if (pendingFor(peerId) > 0 && isAlive.test(peerId)) {
                        deliver(peerId);
                    }
                    try {
                        Thread.sleep(DELIVERY_INTERVAL_MS);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            });
        }
    }

    private void deliver(String peerId) {
        Map<String, VersionedValue> missed = hints.get(peerId);
        int delivered = 0;
        try {
            for (Map.Entry<String, VersionedValue> hint : missed.entrySet()) {
                if (!running) return;
                peers.get(peerId).write(hint.getKey(), hint.getValue());
                // Only remove this exact version: a newer one may have been stored in the meantime
                missed.remove(hint.getKey(), hint.getValue());
                delivered++;
            }
        } catch (IOException e) {
            // Peer is down again. The remaining hints are kept for the next attempt.
        }
        if (delivered > 0) {
            System.out.println("[HintedHandoff] Delivered " + delivered + " missed writes to " + peerId);
        }
    }

    void close() {
        running = false;
    }
}
