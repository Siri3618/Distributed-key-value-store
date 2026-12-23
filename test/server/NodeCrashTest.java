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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Runs every node as its own process and kills them without warning while clients are writing.
 * The rule being tested: a write that was answered with OK is never lost.
 */
@Timeout(90)
class NodeCrashTest {
    private static final int WRITERS = 4;
    private static final int KEYS_PER_WRITER = 25;

    @TempDir
    File dir;

    private final int[] ports = new int[3];
    private final Process[] processes = new Process[3];

    // Every key counts up from 1. These hold the highest number that was confirmed with OK.
    private final int[][] confirmed = new int[WRITERS][KEYS_PER_WRITER];
    private final AtomicInteger writes = new AtomicInteger();
    private final List<String> errors = new ArrayList<>();
    private volatile boolean writing = true;

    @AfterEach
    void killAll() throws Exception {
        for (Process process : processes) {
            if (process != null) process.destroyForcibly().waitFor();
        }
    }

    private void start(int node) throws Exception {
        List<String> command = new ArrayList<>(List.of(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "-cp", System.getProperty("java.class.path"), "server.KVNode", "node-" + (node + 1), "" + ports[node]));
        for (int peer = 0; peer < 3; peer++) {
            if (peer != node) command.add("node-" + (peer + 1) + ":127.0.0.1:" + ports[peer]);
        }
        processes[node] = new ProcessBuilder(command).directory(dir).redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.appendTo(new File(dir, "node-" + (node + 1) + ".out"))).start();
        long deadline = System.currentTimeMillis() + 15_000;
        while (true) {
            try (Client client = new Client(node)) {
                if (client.send("PING").equals("PONG")) return;
            } catch (IOException e) {
                assertTrue(System.currentTimeMillis() < deadline, "node-" + (node + 1) + " did not start");
                Thread.sleep(50);
            }
        }
    }

    private void kill(int node) throws Exception {
        processes[node].destroyForcibly().waitFor();
    }

    private class Client implements AutoCloseable {
        private final Socket socket = new Socket();
        private final PrintWriter out;
        private final BufferedReader in;

        Client(int node) throws IOException {
            socket.connect(new InetSocketAddress("127.0.0.1", ports[node]), 2000);
            socket.setSoTimeout(5000);
            out = new PrintWriter(socket.getOutputStream(), true);
            in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        }

        String send(String command) throws IOException {
            out.println(command);
            String response = in.readLine();
            if (response == null) throw new IOException("Connection closed");
            return response;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    /** Writes through node-1 until told to stop, or until node-1 is killed. */
    private void write(int writer) {
        try (Client client = new Client(0)) {
            for (int number = 1; writing; number++) {
                for (int k = 0; k < KEYS_PER_WRITER; k++) {
                    String response = client.send("PUT w" + writer + "-" + k + " " + number);
                    if (response.equals("OK")) {
                        confirmed[writer][k] = number;
                        writes.incrementAndGet();
                    } else {
                        synchronized (errors) {
                            errors.add(response);
                        }
                    }
                }
            }
        } catch (IOException e) {
            // node-1 was killed. The write in progress was not confirmed, so it may or may not exist.
        }
    }

    private void assertNoConfirmedWriteIsLost(int throughNode) throws IOException {
        try (Client client = new Client(throughNode)) {
            for (int w = 0; w < WRITERS; w++) {
                for (int k = 0; k < KEYS_PER_WRITER; k++) {
                    String response = client.send("GET w" + w + "-" + k);
                    assertTrue(response.startsWith("VALUE "), response);
                    int number = Integer.parseInt(response.substring("VALUE ".length()));
                    assertTrue(number >= confirmed[w][k],
                        "w" + w + "-" + k + ": confirmed " + confirmed[w][k] + " but read " + number);
                }
            }
        }
    }

    @Test
    void confirmedWritesSurviveNodeCrashes() throws Exception {
        for (int i = 0; i < 3; i++) {
            try (ServerSocket socket = new ServerSocket(0)) {
                ports[i] = socket.getLocalPort();
            }
        }
        for (int i = 0; i < 3; i++) {
            start(i);
        }
        List<Thread> writers = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++) {
            int writer = w;
            writers.add(Thread.ofVirtual().start(() -> write(writer)));
        }

        Thread.sleep(1000);
        kill(2);
        Thread.sleep(2000);
        synchronized (errors) {
            assertEquals(List.of(), errors, "losing one replica must not fail any request");
        }

        // node-3 comes back out of date. Before it can catch up, node-1 dies, and node-1 is the only one that
        // knows what node-3 missed. Now node-2 has the only current copy of many keys.
        start(2);
        kill(0);
        writing = false;
        for (Thread writer : writers) {
            writer.join();
        }
        assertTrue(writes.get() >= WRITERS * KEYS_PER_WRITER, "too few writes for a meaningful test: " + writes);
        assertNoConfirmedWriteIsLost(1);
        assertNoConfirmedWriteIsLost(2);

        // Finally, the whole cluster goes down and comes back
        kill(1);
        kill(2);
        for (int i = 0; i < 3; i++) {
            start(i);
        }
        for (int i = 0; i < 3; i++) {
            assertNoConfirmedWriteIsLost(i);
        }
        System.out.println("Checked " + writes + " confirmed writes across 4 crashes");
    }
}
