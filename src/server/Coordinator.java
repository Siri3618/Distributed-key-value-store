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

    /** A request in progress. Used by one thread at a time, only the queue is shared with the replica calls. */
    private static class Request {
        final ReplicaCall call;
        final int replicaCount;
        final BlockingQueue<Reply> incoming = new LinkedBlockingQueue<>();
        final List<String> skipped = new ArrayList<>(); // marked dead, and not asked so far
        int outstanding = 0; // asked, but no reply taken from the queue yet

        Request(ReplicaCall call, int replicaCount) {
            this.call = call;
            this.replicaCount = replicaCount;
        }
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
        Request request = send(replicas, replica -> new Reply(replica, readFrom(replica, key), 0, null));
        List<Reply> replies = awaitQuorum("Read", request, quorum.readQuorum());

        VersionedValue newest = newestOf(replies);
        executor.submit(() -> repair(key, replies, request));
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
        Request request = send(replicas, replica -> new Reply(replica, null, writeTo(replica, key, version), null));

        long newerTimestamp = 0;
        try {
            for (Reply reply : awaitQuorum("Write", request, quorum.writeQuorum())) {
                newerTimestamp = Math.max(newerTimestamp, reply.staleTimestamp());
            }
        } finally {
            for (String replica : request.skipped) {
                handoff.store(replica, key, version);
            }
        }
        localNode.observeTimestamp(newerTimestamp);
        return newerTimestamp;
    }

    /** Asks all replicas in parallel, except those marked dead: usually the others are enough. */
    private Request send(List<String> replicas, ReplicaCall call) {
        Request request = new Request(call, replicas.size());
        for (String replica : replicas) {
            if (replica.equals(localNode.getNodeId()) || isAlive.test(replica)) {
                ask(request, replica);
            } else {
                request.skipped.add(replica);
            }
        }
        return request;
    }

    /** Calls a replica on its own virtual thread. Exactly one reply arrives in the queue. */
    private void ask(Request request, String replica) {
        request.outstanding++;
        executor.submit(() -> {
            try {
                request.incoming.add(request.call.send(replica));
            } catch (IOException e) {
                request.incoming.add(new Reply(replica, null, 0, e));
            } catch (RuntimeException e) {
                request.incoming.add(new Reply(replica, null, 0, new IOException(e)));
            }
        });
    }

    /**
     * Returns as soon as enough replicas succeeded, or fails as soon as that has become impossible.
     *
     * If the quorum cannot be reached without the replicas marked dead, they are asked as well. The mark can
     * be a few seconds out of date, so a replica that has just restarted must not make a request fail.
     */
    private List<Reply> awaitQuorum(String operation, Request request, int needed) throws IOException {
        int allowedFailures = request.replicaCount - needed;
        List<Reply> successes = new ArrayList<>();
        int failures = 0;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REQUEST_TIMEOUT_MS);
        while (successes.size() < needed && failures <= allowedFailures) {
            if (failures + request.skipped.size() > allowedFailures) {
                for (String replica : request.skipped) {
                    ask(request, replica);
                }
                request.skipped.clear();
            }
            Reply reply = poll(request, deadline);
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

    /** Returns the next reply, or null if none arrived before the deadline. */
    private static Reply poll(Request request, long deadline) {
        try {
            Reply reply = request.incoming.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (reply != null) request.outstanding--;
            return reply;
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
        return peers.get(replica).read(key);
    }

    /**
     * Read repair: runs after the client has its answer. Collects the remaining replies and sends the newest
     * version to every replica that returned an older one.
     */
    private void repair(String key, List<Reply> firstReplies, Request request) {
        List<Reply> replies = new ArrayList<>(firstReplies);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REQUEST_TIMEOUT_MS);
        while (request.outstanding > 0) {
            Reply reply = poll(request, deadline);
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
