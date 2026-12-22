package server;

import hashing.ConsistentHashRing;
import health.HeartbeatMonitor;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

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
    private static final int DEFAULT_VIRTUAL_NODES = 150;
    private static final int ACCEPT_BACKLOG = 1024; // connections waiting for accept() during a burst

    private final String nodeId;
    private final int port;
    private final Store store;
    private final WAL wal;
    private final Replicator replicator;
    private final Map<String, String> peerIdToAddress;
    private final ConsistentHashRing ring = new ConsistentHashRing(DEFAULT_VIRTUAL_NODES);
    private final ReentrantLock writeLock = new ReentrantLock();
    private HeartbeatMonitor heartbeatMonitor;
    private volatile ServerSocket serverSocket;
    private final Set<Socket> clientSockets = ConcurrentHashMap.newKeySet();
    private final Map<String, ConnectionPool> peerConnectionPools = new HashMap<>(); // by node ID
    private final ExecutorService clientExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean stopped = new AtomicBoolean();
    private volatile boolean running = true;

    public KVNode(String nodeId, int port, Map<String, String> peerIdToAddress, File walDir) throws IOException {
        this.nodeId = nodeId;
        this.port = port;
        this.peerIdToAddress = peerIdToAddress;
        
        this.store = new Store();
        this.wal = new WAL(walDir, nodeId);
        
        // Rebuild state from log
        this.wal.replay(store);

        // Setup connection pools for forwarding
        for (Map.Entry<String, String> peer : peerIdToAddress.entrySet()) {
            String[] hostPort = peer.getValue().split(":");
            if (hostPort.length == 2) {
                String host = hostPort[0];
                int p = Integer.parseInt(hostPort[1]);
                this.peerConnectionPools.put(peer.getKey(), new ConnectionPool(host, p, 10)); // 10 connections max per peer
            }
        }

        // Setup replicator for propagating writes
        List<String> peerAddresses = new ArrayList<>(peerIdToAddress.values());
        this.replicator = new Replicator(nodeId, peerAddresses);

        // Setup consistent hash ring. It holds node IDs, not addresses: the same node can be reached as
        // "localhost" or "127.0.0.1", but every server must place it at the same ring positions.
        ring.addNode(nodeId);
        for (String peerId : peerIdToAddress.keySet()) {
            ring.addNode(peerId); // Initially, assume all peers are active
        }
    }

    /**
     * Applies a PUT to this node: log, then memory, then queue for replication.
     *
     * The three steps happen under one lock so that all of them see concurrent writes in the same order.
     * Otherwise two writes to one key could be logged as A,B but applied to memory as B,A, and the value
     * would change after a restart (or differ on a replica).
     */
    void put(String key, String value, boolean replicate) throws IOException {
        writeLock.lock();
        try {
            wal.appendPut(key, value);
            store.put(key, value);
            if (replicate) {
                replicator.replicatePut(key, value);
            }
        } finally {
            writeLock.unlock();
        }
    }

    /** Applies a DELETE to this node, in the same way as put. Returns whether the key existed. */
    boolean delete(String key, boolean replicate) throws IOException {
        writeLock.lock();
        try {
            wal.appendDelete(key);
            boolean existed = store.delete(key);
            if (replicate) {
                replicator.replicateDelete(key);
            }
            return existed;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Changes the virtual node count. This updates the existing ring, which HeartbeatMonitor shares, so
     * nodes that are currently marked dead stay out of it and later failures still take effect.
     */
    public void reconfigureRing(int newVirtualNodes) {
        ring.setVirtualNodes(newVirtualNodes);
        System.out.println("[Node-" + nodeId + "] Reconfigured consistent hash ring with "
                           + newVirtualNodes + " virtual nodes. Total ring positions: " + ring.getRingSize());
    }

    public void start() {
        // Start HeartbeatMonitor
        this.heartbeatMonitor = new HeartbeatMonitor(nodeId, peerIdToAddress, ring);
        this.heartbeatMonitor.start();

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
        for (ConnectionPool pool : peerConnectionPools.values()) {
            pool.shutdown();
        }
        if (heartbeatMonitor != null) {
            heartbeatMonitor.shutdown();
        }
        if (replicator != null) {
            replicator.shutdown();
        }
        if (wal != null) {
            wal.close();
        }
        System.out.println("[Node-" + nodeId + "] Cleanly stopped.");
    }

    // Getters
    public String getNodeId() { return nodeId; }
    public Store getStore() { return store; }
    public ConsistentHashRing getRing() { return ring; }
    public ConnectionPool getConnectionPool(String peerId) { return peerConnectionPools.get(peerId); }

    /**
     * Entry point to launch a single node.
     * Arguments: <nodeId> <port> <peer1_id>:<peer1_address> <peer2_id>:<peer2_address> ...
     * Example: node-1 8001 node-2:localhost:8002 node-3:localhost:8003
     */
    public static void main(String[] args) {
        if (args.length < 2) {
            System.err.println("Usage: java server.KVNode <nodeId> <port> [peerId:peerAddr ...]");
            System.exit(1);
        }

        String nodeId = args[0];
        int port = Integer.parseInt(args[1]);
        Map<String, String> peerIdToAddress = new HashMap<>();

        for (int i = 2; i < args.length; i++) {
            String[] parts = args[i].split(":", 2);
            if (parts.length == 2) {
                peerIdToAddress.put(parts[0], parts[1]);
            }
        }

        try {
            KVNode node = new KVNode(nodeId, port, peerIdToAddress, new File("wal"));
            
            // Register shutdown hook for clean termination
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\n[ShutdownHook] Terminating node " + nodeId);
                node.stop();
            }));

            node.start();
        } catch (IOException e) {
            System.err.println("Failed to start KVNode: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
}
