package server;

import hashing.ConsistentHashRing;
import health.HeartbeatMonitor;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * KVNode represents a physical node in the distributed key-value store.
 *
 * Why one virtual thread per connection:
 * Connections are long-lived and mostly idle, and a handler blocks while it waits for the next command.
 * With a fixed pool of 50 threads, 50 idle clients would occupy every thread, and new connections,
 * including heartbeats from other nodes, would never be answered: a healthy node would look dead.
 * Virtual threads (Java 21) give up their OS thread while blocked, so thousands of idle connections are
 * cheap and the handler can stay simple blocking code.
 */
public class KVNode {
    private static final int VIRTUAL_NODES = 150;
    private static final int DEFAULT_REPLICAS = 3;
    private static final Set<String> OPTIONS = Set.of("--replicas", "--write-quorum", "--read-quorum");
    private static final int ACCEPT_BACKLOG = 1024; // connections waiting for accept() during a burst

    private final String nodeId;
    private final int port;
    private final Store store;
    private final WAL wal;
    private final HybridClock clock = new HybridClock();
    private final Map<String, ReplicaClient> peers = new HashMap<>(); // by node ID
    private final HeartbeatMonitor heartbeatMonitor;
    private final HintedHandoff handoff;
    private final Coordinator coordinator;
    private volatile ServerSocket serverSocket;
    private final Set<Socket> clientSockets = ConcurrentHashMap.newKeySet();
    private final ExecutorService clientExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean stopped = new AtomicBoolean();
    private volatile boolean running = true;

    public KVNode(String nodeId, int port, Map<String, String> peerIdToAddress, QuorumConfig quorum, File walDir)
            throws IOException {
        if (quorum.replicas() > peerIdToAddress.size() + 1) {
            throw new IllegalArgumentException("Cannot keep " + quorum.replicas() + " replicas on "
                                               + (peerIdToAddress.size() + 1) + " nodes");
        }
        this.nodeId = nodeId;
        this.port = port;
        this.store = new Store();
        this.wal = new WAL(walDir, nodeId);
        
        // Rebuild state from log
        this.wal.replay(store);

        for (VersionedValue value : store.snapshot().values()) {
            clock.observe(value.timestamp());
        }

        // Setup consistent hash ring. It holds node IDs, not addresses: the same node can be reached as
        // "localhost" or "127.0.0.1", but every server must place it at the same ring positions.
        ConsistentHashRing ring = new ConsistentHashRing(VIRTUAL_NODES);
        ring.addNode(nodeId);
        for (Map.Entry<String, String> peer : peerIdToAddress.entrySet()) {
            ring.addNode(peer.getKey());
            peers.put(peer.getKey(), new ReplicaClient(peer.getValue()));
        }

        this.heartbeatMonitor = new HeartbeatMonitor(nodeId, peerIdToAddress);
        this.handoff = new HintedHandoff(peers, heartbeatMonitor::isAlive);
        this.coordinator = new Coordinator(this, ring, quorum, peers, heartbeatMonitor::isAlive, handoff);
    }

    /**
     * Applies a write to this node's own copy: first the log, then memory.
     *
     * No lock is needed around the two steps. Concurrent writes may reach the log and memory in different
     * orders, but both keep the highest version, so a restart always rebuilds the same state.
     *
     * Returns 0 if this version is now stored, or the timestamp of a newer one that is kept instead.
     */
    long applyWrite(String key, VersionedValue value) throws IOException {
        clock.observe(value.timestamp());
        VersionedValue stored = store.get(key);
        if (value.equals(stored)) {
            return 0; // repeated delivery
        }
        if (value.isNewerThan(stored)) {
            wal.append(key, value);
            stored = store.apply(key, value);
        }
        return stored.isNewerThan(value) ? stored.timestamp() : 0;
    }

    /** Stamps a new write. A null value means delete. */
    VersionedValue newVersion(String value) {
        return new VersionedValue(clock.next(), nodeId, value);
    }

    void observeTimestamp(long timestamp) {
        clock.observe(timestamp);
    }

    public void start() {
        heartbeatMonitor.start();
        handoff.start();

        try {
            ServerSocket listener = new ServerSocket();
            this.serverSocket = listener;
            listener.bind(new InetSocketAddress(port), ACCEPT_BACKLOG);
            System.out.println("[Node-" + nodeId + "] TCP Server started on port " + port);
            
            while (running) {
                Socket clientSocket = listener.accept();
                clientSockets.add(clientSocket);
                clientExecutor.submit(() -> {
                    try {
                        clientSocket.setTcpNoDelay(true); // Disable Nagle's algorithm for low latency
                        new ClientHandler(clientSocket, this).run();
                    } catch (IOException e) {
                        // Client already disconnected
                    } finally {
                        clientSockets.remove(clientSocket);
                    }
                });
            }
        } catch (IOException e) {
            if (running) {
                System.err.println("[Node-" + nodeId + "] Server socket exception: " + e.getMessage());
            }
        } catch (RejectedExecutionException e) {
            // A connection arrived while the node was stopping
        } finally {
            cleanup();
        }
    }

    public void stop() {
        this.running = false;
        cleanup();
    }

    private void cleanup() {
        if (!stopped.compareAndSet(false, true)) {
            return; // stop() and start() both end here
        }
        if (serverSocket != null && !serverSocket.isClosed()) {
            try {
                serverSocket.close();
            } catch (IOException e) {
                // Ignore
            }
        }
        clientExecutor.shutdown();
        for (Socket clientSocket : clientSockets) {
            try {
                clientSocket.close(); // Unblocks handlers waiting for the next command
            } catch (IOException e) {
                // Ignore
            }
        }
        heartbeatMonitor.shutdown();
        handoff.close();
        coordinator.close();
        for (ReplicaClient peer : peers.values()) {
            peer.close();
        }
        wal.close();
        System.out.println("[Node-" + nodeId + "] Cleanly stopped.");
    }

    // Getters
    public String getNodeId() { return nodeId; }
    public Store getStore() { return store; }
    Coordinator getCoordinator() { return coordinator; }
    HintedHandoff getHandoff() { return handoff; }
    HeartbeatMonitor getHeartbeatMonitor() { return heartbeatMonitor; }

    /**
     * Entry point to launch a single node.
     * Arguments: <nodeId> <port> <peer1_id>:<peer1_address> ... [--replicas=N] [--write-quorum=W] [--read-quorum=R]
     * Example: node-1 8001 node-2:localhost:8002 node-3:localhost:8003
     *
     * Every node must be started with the same members and the same options. By default each key is stored on
     * 3 nodes (or on all, if there are fewer), and quorums are majorities.
     */
    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: java server.KVNode <nodeId> <port> [peerId:host:port ...]"
                               + " [--replicas=N] [--write-quorum=W] [--read-quorum=R]");
            System.exit(1);
        }

        String nodeId = args[0];
        int port = Integer.parseInt(args[1]);
        Map<String, String> peerIdToAddress = new HashMap<>();

        Map<String, Integer> options = new HashMap<>();

        try {
            for (int i = 2; i < args.length; i++) {
                boolean isOption = args[i].startsWith("--");
                String[] parts = args[i].split(isOption ? "=" : ":", 2);
                if (parts.length != 2 || (isOption && !OPTIONS.contains(parts[0]))) {
                    throw new IllegalArgumentException("Invalid argument " + args[i]);
                }
                if (isOption) {
                    options.put(parts[0], Integer.parseInt(parts[1]));
                } else {
                    peerIdToAddress.put(parts[0], parts[1]);
                }
            }
            int replicas = options.getOrDefault("--replicas", Math.min(DEFAULT_REPLICAS, peerIdToAddress.size() + 1));
            QuorumConfig majority = QuorumConfig.majority(replicas);
            QuorumConfig quorum = new QuorumConfig(replicas,
                options.getOrDefault("--write-quorum", majority.writeQuorum()),
                options.getOrDefault("--read-quorum", majority.readQuorum()));
            System.out.println("[Node-" + nodeId + "] " + quorum);
            if (!quorum.readsSeeLatestWrite()) {
                System.out.println("[Node-" + nodeId + "] Note: R + W <= N, so reads may return old values.");
            }

            KVNode node = new KVNode(nodeId, port, peerIdToAddress, quorum, new File("wal"));
            
            // Register shutdown hook for clean termination
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\n[ShutdownHook] Terminating node " + nodeId);
                node.stop();
            }));

            node.start();
        } catch (IOException | IllegalArgumentException e) {
            System.err.println("Failed to start KVNode: " + e.getMessage());
            System.exit(1);
        }
    }
}
