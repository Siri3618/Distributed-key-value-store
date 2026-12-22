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
            Map<String, String> peers = new HashMap<>();
            for (int j = 0; j < size; j++) {
                // The nodes know each other under different names for the same machine
                String host = (i + j) % 2 == 0 ? "localhost" : "127.0.0.1";
                if (j != i) peers.put("node-" + (j + 1), host + ":" + ports[j]);
            }
            KVNode node = new KVNode("node-" + (i + 1), ports[i], peers, walDir);
            nodes.add(node);
            Thread.ofPlatform().daemon().start(node::start);
        }
        for (int i = 0; i < size; i++) {
            int port = ports[i];
            waitFor("node on port " + port, 10_000, () -> {
                try (Connection c = new Connection(port)) {
                    return c.send("PING").equals("PONG");
                } catch (IOException e) {
                    return false;
                }
            });
        }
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
            Map<String, String> first = nodes.get(0).getStore().getRawData();
            return first.size() == keys
                && first.equals(nodes.get(1).getStore().getRawData())
                && first.equals(nodes.get(2).getStore().getRawData());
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
    void deadNodeLeavesTheRingEvenAfterRingWasReconfigured() throws Exception {
        startCluster(3);
        try (Connection c = new Connection(ports[0])) {
            assertEquals("OK", c.send("CONFIG_RING 20"));
            nodes.get(2).stop();
            waitFor("node-3 to be removed from the ring", 40_000, () -> nodes.get(0).getRing().getRingSize() == 40);
            for (int i = 0; i < 50; i++) {
                assertEquals("OK", c.send("PUT k" + i + " v"));
            }
        }
    }

    @Test
    void invalidRingSizeIsRejected() throws Exception {
        startCluster(1);
        try (Connection c = new Connection(ports[0])) {
            assertTrue(c.send("CONFIG_RING 0").startsWith("ERROR"));
            assertEquals("OK", c.send("PUT k v"));
        }
    }

    @Test
    void restartReproducesTheLastValueOfContendedKeys() throws Exception {
        KVNode node = new KVNode("node-1", 0, Map.of(), walDir);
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
                        node.put("k" + i, value, false);
                    }
                    return null;
                }));
            }
            for (Future<?> result : results) {
                result.get();
            }
        }
        Map<String, String> beforeRestart = Map.copyOf(node.getStore().getRawData());
        node.stop();

        KVNode restarted = new KVNode("node-1", 0, Map.of(), walDir);
        nodes.add(restarted);
        assertEquals(beforeRestart, restarted.getStore().getRawData());
    }
}
