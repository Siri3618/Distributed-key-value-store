package server;

import hashing.ConsistentHashRing;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Coordinator executes client requests against the N replicas of a key. Any node can coordinate any key.
 *
 * Write: stamp a version, send it to all N replicas in parallel, answer OK after W confirmations.
 * Read:  ask all N replicas in parallel, wait for R answers, return the newest version among them.
 *
 * Failures: with N=3 and W=R=2, one replica can be down without any request failing, and without waiting
 * for failure detection, since the other two are already being asked. A replica that missed a write catches
 * up through hinted handoff or read repair. If fewer than W (or R) replicas answer, the client gets an
 * error: the system prefers refusing a request to returning something that may be wrong.
 *
 * A write that failed with an error may still have reached some replicas and can become visible later.
 */
class Coordinator {
    private static final long REQUEST_TIMEOUT_MS = 3000;

    /** What one replica answered. For a write, only staleTimestamp is used. For a read, only value. */
    private record Reply(String replica, VersionedValue value, long staleTimestamp, IOException error) { }

    private interface ReplicaCall {
        Reply send(String replica) throws IOException;
    }

    private final KVNode localNode;
    private final ConsistentHashRing ring;
    private final QuorumConfig quorum;
    private final Map<String, ReplicaClient> peers;
    private final Predicate<String> isAlive;
    private final HintedHandoff handoff;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    Coordinator(KVNode localNode, ConsistentHashRing ring, QuorumConfig quorum, Map<String, ReplicaClient> peers,
                Predicate<String> isAlive, HintedHandoff handoff) {
        this.localNode = localNode;
        this.ring = ring;
        this.quorum = quorum;
        this.peers = peers;
        this.isAlive = isAlive;
        this.handoff = handoff;
    }

    void put(String key, String value) throws IOException {
        write(key, value);
    }

    /** Deletes a key by writing a tombstone. Returns whether the key existed. */
    boolean delete(String key) throws IOException {
        if (get(key) == null) {
            return false;
        }
        write(key, null);
        return true;
    }

    /** Returns the current value, or null if the key does not exist. */
    String get(String key) throws IOException {
        List<String> replicas = ring.getNodesForKey(key, quorum.replicas());
        BlockingQueue<Reply> incoming = sendToAll(replicas, replica -> new Reply(replica, readFrom(replica, key), 0, null));
        List<Reply> replies = awaitQuorum("Read", incoming, replicas.size(), quorum.readQuorum());

        VersionedValue newest = newestOf(replies);
        executor.submit(() -> repair(key, replies, incoming, replicas.size()));
        return newest == null ? null : newest.value();
    }

    private void write(String key, String value) throws IOException {
        long newerTimestamp = tryWrite(key, value);
        if (newerTimestamp > 0) {
            // A replica already holds a higher version, so this write would be ignored there. Either it
            // competes with a concurrent write, or an earlier write was stamped by a node whose clock is
            // ahead of ours. In the second case the client would lose a write that came later. So try again
            // with a version above the one we were shown.
            //
            // One retry is enough: if 2W > N, the W replicas that answered include one from every write
            // acknowledged before we started. Anything still newer must have been written concurrently, and
            // then either order is correct.
            tryWrite(key, value);
        }
    }

    /** Returns 0, or the timestamp of a newer version that was found on a replica. */
    private long tryWrite(String key, String value) throws IOException {
        VersionedValue version = localNode.newVersion(value);
        List<String> replicas = ring.getNodesForKey(key, quorum.replicas());
        BlockingQueue<Reply> incoming = sendToAll(replicas, replica -> new Reply(replica, null, writeTo(replica, key, version), null));

        long newerTimestamp = 0;
        for (Reply reply : awaitQuorum("Write", incoming, replicas.size(), quorum.writeQuorum())) {
            newerTimestamp = Math.max(newerTimestamp, reply.staleTimestamp());
        }
        localNode.observeTimestamp(newerTimestamp);
        return newerTimestamp;
    }

    /** Calls every replica on its own virtual thread. Exactly one reply per replica arrives in the queue. */
    private BlockingQueue<Reply> sendToAll(List<String> replicas, ReplicaCall call) {
        BlockingQueue<Reply> incoming = new LinkedBlockingQueue<>();
        for (String replica : replicas) {
            executor.submit(() -> {
                try {
                    incoming.add(call.send(replica));
                } catch (IOException e) {
                    incoming.add(new Reply(replica, null, 0, e));
                } catch (RuntimeException e) {
                    incoming.add(new Reply(replica, null, 0, new IOException(e)));
                }
            });
        }
        return incoming;
    }

    /** Returns as soon as enough replicas succeeded, or fails as soon as that has become impossible. */
    private List<Reply> awaitQuorum(String operation, BlockingQueue<Reply> incoming, int total, int needed) throws IOException {
        List<Reply> successes = new ArrayList<>();
        int failures = 0;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REQUEST_TIMEOUT_MS);
        while (successes.size() < needed && failures <= total - needed) {
            Reply reply = poll(incoming, deadline);
            if (reply == null) {
                break; // timed out
            }
            if (reply.error() == null) {
                successes.add(reply);
            } else {
                failures++;
            }
        }
        if (successes.size() < needed) {
            throw new IOException(operation + " quorum not reached: " + successes.size() + " of " + needed
                                  + " required replicas answered");
        }
        return successes;
    }

    private static Reply poll(BlockingQueue<Reply> incoming, long deadline) {
        try {
            return incoming.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private long writeTo(String replica, String key, VersionedValue value) throws IOException {
        if (replica.equals(localNode.getNodeId())) {
            return localNode.applyWrite(key, value);
        }
        try {
            checkAlive(replica);
            return peers.get(replica).write(key, value);
        } catch (IOException e) {
            handoff.store(replica, key, value);
            throw e;
        }
    }

    private VersionedValue readFrom(String replica, String key) throws IOException {
        if (replica.equals(localNode.getNodeId())) {
            return localNode.getStore().get(key);
        }
        checkAlive(replica);
        return peers.get(replica).read(key);
    }

    /** Skips replicas that are known to be down, instead of waiting for the connection to fail. */
    private void checkAlive(String replica) throws IOException {
        if (!isAlive.test(replica)) {
            throw new IOException(replica + " is down");
        }
    }

    /**
     * Read repair: runs after the client has its answer. Collects the remaining replies and sends the newest
     * version to every replica that returned an older one.
     */
    private void repair(String key, List<Reply> firstReplies, BlockingQueue<Reply> incoming, int total) {
        List<Reply> replies = new ArrayList<>(firstReplies);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REQUEST_TIMEOUT_MS);
        for (int i = firstReplies.size(); i < total; i++) {
            Reply reply = poll(incoming, deadline);
            if (reply == null) break;
            if (reply.error() == null) replies.add(reply);
        }

        VersionedValue newest = newestOf(replies);
        if (newest == null) return;
        for (Reply reply : replies) {
            if (newest.isNewerThan(reply.value())) {
                try {
                    writeTo(reply.replica(), key, newest);
                } catch (IOException e) {
                    // Not repaired now. The next read, or the hint, will try again.
                }
            }
        }
    }

    private static VersionedValue newestOf(List<Reply> replies) {
        VersionedValue newest = null;
        for (Reply reply : replies) {
            newest = VersionedValue.newest(newest, reply.value());
        }
        return newest;
    }

    void close() {
        executor.shutdown();
    }
}
