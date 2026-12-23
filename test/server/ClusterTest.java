package server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Runs real nodes in this JVM and talks to them over TCP. */
@Timeout(60)
class ClusterTest {
    @TempDir
    File walDir;

    private final List<KVNode> nodes = new ArrayList<>();
    private int[] ports;

    @AfterEach
    void stopNodes() {
        nodes.forEach(KVNode::stop);
    }

    private void startCluster(int size) throws Exception {
        ports = new int[size];
        List<ServerSocket> reserved = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            ServerSocket socket = new ServerSocket(0);
            reserved.add(socket);
            ports[i] = socket.getLocalPort();
        }
        for (ServerSocket socket : reserved) {
            socket.close();
        }
        for (int i = 0; i < size; i++) {
            nodes.add(startNode(i));
        }
    }

    private KVNode startNode(int index) throws Exception {
        Map<String, String> peers = new HashMap<>();
        for (int j = 0; j < ports.length; j++) {
            // The nodes know each other under different names for the same machine
            String host = (index + j) % 2 == 0 ? "localhost" : "127.0.0.1";
            if (j != index) peers.put("node-" + (j + 1), host + ":" + ports[j]);
        }
        QuorumConfig quorum = QuorumConfig.majority(Math.min(3, ports.length));
        KVNode node = new KVNode("node-" + (index + 1), ports[index], peers, quorum, walDir);
        Thread.ofPlatform().daemon().start(node::start);
        waitFor("node-" + (index + 1), 10_000, () -> {
            try (Connection c = new Connection(ports[index])) {
                return c.send("PING").equals("PONG");
            } catch (IOException e) {
                return false;
            }
        });
        return node;
    }

    private void restartNode(int index) throws Exception {
        nodes.set(index, startNode(index));
    }

    private interface Condition {
        boolean isTrue() throws Exception;
    }

    private static void waitFor(String what, long timeoutMs, Condition condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.isTrue()) {
            assertTrue(System.currentTimeMillis() < deadline, "Timed out waiting for " + what);
            Thread.sleep(50);
        }
    }

    private static class Connection implements AutoCloseable {
        private final Socket socket = new Socket();
        private final PrintWriter out;
        private final BufferedReader in;

        Connection(int port) throws IOException {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5000);
            socket.setSoTimeout(5000);
            out = new PrintWriter(socket.getOutputStream(), true);
            in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        }

        String send(String command) throws IOException {
            out.println(command);
            return String.valueOf(in.readLine());
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    @Test
    void anyNodeServesAnyKey() throws Exception {
        startCluster(3);
        try (Connection a = new Connection(ports[0]); Connection b = new Connection(ports[1])) {
            for (int i = 0; i < 50; i++) {
                assertEquals("OK", a.send("PUT k" + i + " some value " + i));
                assertEquals("VALUE some value " + i, b.send("GET k" + i));
                assertEquals("OK", b.send("DELETE k" + i));
                assertEquals("NOT_FOUND", a.send("GET k" + i));
            }
        }
    }

    @Test
    void replicasConvergeAfterConcurrentWritesThroughDifferentNodes() throws Exception {
        startCluster(3);
        int keys = 300;
        CyclicBarrier sameKeyAtOnce = new CyclicBarrier(3);
        try (ExecutorService clients = Executors.newFixedThreadPool(3)) {
            List<Future<?>> writers = new ArrayList<>();
            for (int port : ports) {
                writers.add(clients.submit(() -> {
                    try (Connection c = new Connection(port)) {
                        for (int i = 0; i < keys; i++) {
                            sameKeyAtOnce.await();
                            assertEquals("OK", c.send("PUT k" + i + " from-" + port));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> writer : writers) {
                writer.get();
            }
        }
        waitFor("replicas to converge", 10_000, () -> {
            Map<String, VersionedValue> first = nodes.get(0).getStore().snapshot();
            return first.size() == keys
                && first.equals(nodes.get(1).getStore().snapshot())
                && first.equals(nodes.get(2).getStore().snapshot());
        });
    }

    @Test
    void idleClientsDoNotBlockNewConnections() throws Exception {
        startCluster(1);
        List<Connection> clients = new ArrayList<>();
        try {
            for (int i = 0; i < 600; i++) {
                clients.add(new Connection(ports[0]));
            }
            try (Connection late = new Connection(ports[0])) {
                assertEquals("PONG", late.send("PING"));
            }
            for (Connection client : clients) {
                assertEquals("PONG", client.send("PING"));
            }
        } finally {
            for (Connection client : clients) {
                client.close();
            }
        }
    }

    @Test
    void restartReproducesTheLastValueOfContendedKeys() throws Exception {
        KVNode node = new KVNode("node-1", 0, Map.of(), QuorumConfig.majority(1), walDir);
        int threads = 4;
        int keys = 20_000;
        AtomicInteger arrived = new AtomicInteger();
        try (ExecutorService writers = Executors.newFixedThreadPool(threads)) {
            List<Future<?>> results = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                String value = "writer-" + t;
                results.add(writers.submit(() -> {
                    for (int i = 0; i < keys; i++) {
                        // Busy-wait so that all writers hit the same key at the same moment. A barrier
                        // wakes them one after another, which is too slow to expose the race.
                        arrived.incrementAndGet();
                        while (arrived.get() < (i + 1) * threads) {
                            Thread.yield();
                        }
                        node.applyWrite("k" + i, node.newVersion(value));
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) {
                result.get();
            }
        }
        Map<String, VersionedValue> beforeRestart = node.getStore().snapshot();
        node.stop();

        KVNode restarted = new KVNode("node-1", 0, Map.of(), QuorumConfig.majority(1), walDir);
        nodes.add(restarted);
        assertEquals(beforeRestart, restarted.getStore().snapshot());
    }

    private static String valueOn(KVNode node, String key) {
        VersionedValue stored = node.getStore().get(key);
        return stored == null ? null : stored.value();
    }

    @Test
    void eachKeyIsStoredOnExactlyThreeOfFiveNodes() throws Exception {
        startCluster(5);
        int keys = 300;
        try (Connection c = new Connection(ports[0])) {
            for (int i = 0; i < keys; i++) {
                assertEquals("OK", c.send("PUT k" + i + " v"));
            }
            for (int i = 0; i < keys; i++) {
                assertEquals("VALUE v", c.send("GET k" + i));
            }
        }
        for (int i = 0; i < keys; i++) {
            String key = "k" + i;
            waitFor(key + " on 3 nodes", 5000, () -> nodes.stream().filter(n -> valueOn(n, key) != null).count() == 3);
        }
        for (KVNode node : nodes) {
            int stored = node.getStore().snapshot().size();
            assertTrue(stored < keys * 0.8, node.getNodeId() + " stores " + stored + " of " + keys + " keys");
        }
    }

    @Test
    void noRequestFailsWhenOneReplicaDies() throws Exception {
        startCluster(3);
        nodes.get(2).stop();
        // Starts right away, long before heartbeats notice the failure
        try (Connection a = new Connection(ports[0]); Connection b = new Connection(ports[1])) {
            for (int i = 0; i < 100; i++) {
                assertEquals("OK", a.send("PUT k" + i + " v" + i));
                assertEquals("VALUE v" + i, b.send("GET k" + i));
            }
        }
    }

    @Test
    void requestsFailInsteadOfGuessingWhenTheQuorumIsLost() throws Exception {
        startCluster(3);
        try (Connection c = new Connection(ports[0])) {
            assertEquals("OK", c.send("PUT k v"));
            nodes.get(1).stop();
            nodes.get(2).stop();
            // The number of replicas in the message varies: both failures can arrive before the local answer
            String read = c.send("GET k");
            assertTrue(read.startsWith("ERROR Read quorum not reached"), read);
            String write = c.send("PUT k v2");
            assertTrue(write.startsWith("ERROR Write quorum not reached"), write);
        }
    }

    @Test
    void restartedNodeCountsTowardsTheQuorumBeforeHeartbeatsNoticeIt() throws Exception {
        startCluster(3);
        try (Connection c = new Connection(ports[1])) {
            assertEquals("OK", c.send("PUT k v"));
            nodes.get(2).stop();
            waitFor("node-2 to mark node-3 dead", 30_000, () -> !nodes.get(1).getHeartbeatMonitor().isAlive("node-3"));

            // node-3 is back and node-1 dies, so two of three are up. But node-2 still believes that node-3 is
            // dead and node-1 is alive.
            restartNode(2);
            nodes.get(0).stop();
            assertEquals("VALUE v", c.send("GET k"));
            assertEquals("OK", c.send("PUT k v2"));
            assertEquals("VALUE v2", c.send("GET k"));
        }
    }

    @Test
    void hintedHandoffDeliversMissedWritesAndDeletes() throws Exception {
        startCluster(3);
        try (Connection c = new Connection(ports[0])) {
            assertEquals("OK", c.send("PUT deleted old"));
            waitFor("replication", 5000, () -> valueOn(nodes.get(2), "deleted") != null);
            nodes.get(2).stop();

            assertEquals("OK", c.send("DELETE deleted"));
            for (int i = 0; i < 100; i++) {
                assertEquals("OK", c.send("PUT k" + i + " v" + i));
            }
        }
        waitFor("hints to be stored", 10_000, () -> nodes.get(0).getHandoff().pendingFor("node-3") == 101);
        restartNode(2);

        // Look at node-3's own copy, without reading through the cluster, so that read repair cannot help
        KVNode restarted = nodes.get(2);
        waitFor("missed writes to arrive", 15_000, () -> {
            for (int i = 0; i < 100; i++) {
                if (!("v" + i).equals(valueOn(restarted, "k" + i))) return false;
            }
            return restarted.getStore().get("deleted").isDeleted();
        });
        waitFor("hints to be removed", 5000, () -> nodes.get(0).getHandoff().pendingFor("node-3") == 0);
    }

    @Test
    void readsReturnTheNewestVersionAndRepairStaleReplicas() throws Exception {
        startCluster(3);
        int keys = 50;
        KVNode stale = nodes.get(2);
        for (int i = 0; i < keys; i++) {
            VersionedValue old = nodes.get(0).newVersion("old");
            VersionedValue current = nodes.get(0).newVersion("current");
            nodes.get(0).applyWrite("k" + i, current);
            nodes.get(1).applyWrite("k" + i, current);
            stale.applyWrite("k" + i, old);
        }
        // Read through the stale node itself: its own copy usually answers first
        try (Connection c = new Connection(ports[2])) {
            for (int i = 0; i < keys; i++) {
                assertEquals("VALUE current", c.send("GET k" + i));
            }
        }
        waitFor("read repair", 5000, () -> {
            for (int i = 0; i < keys; i++) {
                if (!"current".equals(valueOn(stale, "k" + i))) return false;
            }
            return true;
        });
    }

    @Test
    void laterWriteWinsEvenIfItsNodesClockIsBehind() throws Exception {
        startCluster(3);
        long hour = 3_600_000_000L; // in microseconds
        long now = System.currentTimeMillis() * 1000;
        try (Connection c = new Connection(ports[0])) {
            for (int i = 1; i <= 50; i++) {
                // Acknowledged by node-2 and node-3, stamped by a clock that is i hours ahead of node-1
                VersionedValue earlier = new VersionedValue(now + i * hour, "node-2", "earlier");
                nodes.get(1).applyWrite("k" + i, earlier);
                nodes.get(2).applyWrite("k" + i, earlier);

                assertEquals("OK", c.send("PUT k" + i + " later"));
                assertEquals("VALUE later", c.send("GET k" + i));
            }
        }
    }
}
