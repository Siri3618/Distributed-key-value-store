package server;

import hashing.ConsistentHashRing;
import health.HeartbeatMonitor;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * KVNode represents a physical node in the distributed key-value store.
 * 
 * Why Thread Pool is used instead of Thread-Per-Request:
 * 1. Resource Exhaustion Prevention: Creating a new thread for every client connection consumes 
 *    significant JVM heap and native memory (typically 1MB per thread stack). Under high concurrent load 
 *    (e.g., 500+ clients), a thread-per-request model will crash the JVM with OutOfMemoryError.
 * 2. High Context-Switching Overhead: When thread count exceeds CPU core count, the OS scheduler spends 
 *    more time switching execution contexts than running actual workload, causing tail latencies to skyrocket.
 * 3. Thread Reuse & Bounded Resources: By using a fixed thread pool (50 threads), we reuse existing threads,
 *    eliminate thread creation/teardown latency, and queue excess requests safely, maintaining high throughput
 *    and stability.
 */
public class KVNode {
    private final String nodeId;
    private final int port;
    private final String address;
    private final Store store;
    private final WAL wal;
    private final Replicator replicator;
    private final Map<String, String> peerIdToAddress;
    private ConsistentHashRing ring;
    private HeartbeatMonitor heartbeatMonitor;
    private ServerSocket serverSocket;
    private final Map<String, ConnectionPool> peerConnectionPools = new HashMap<>();
    private final ExecutorService clientExecutorPool;
    private volatile boolean running = true;
    private int virtualNodes = 150; // Default

    public KVNode(String nodeId, int port, Map<String, String> peerIdToAddress) throws IOException {
        this.nodeId = nodeId;
        this.port = port;
        this.address = "127.0.0.1:" + port;
        this.peerIdToAddress = peerIdToAddress;
        
        this.store = new Store();
        this.wal = new WAL(nodeId);
        
        // Rebuild state from log
        this.wal.replay(store);

        // Setup connection pools for forwarding
        for (String peerAddr : peerIdToAddress.values()) {
            String[] hostPort = peerAddr.split(":");
            if (hostPort.length == 2) {
                String host = hostPort[0];
                int p = Integer.parseInt(hostPort[1]);
                this.peerConnectionPools.put(peerAddr, new ConnectionPool(host, p, 10)); // 10 connections max per peer
            }
        }

        // Setup replicator for propagating writes
        List<String> peerAddresses = new ArrayList<>(peerIdToAddress.values());
        this.replicator = new Replicator(nodeId, peerAddresses);

        // Setup consistent hash ring
        reconfigureRing(virtualNodes);

        // Setup fixed thread pool for handling clients
        this.clientExecutorPool = Executors.newFixedThreadPool(50, r -> {
            Thread t = new Thread(r, "KVClientHandler-" + nodeId);
            t.setDaemon(true);
            return t;
        });
    }

    public synchronized void reconfigureRing(int newVirtualNodes) {
        this.virtualNodes = newVirtualNodes;
        ConsistentHashRing newRing = new ConsistentHashRing(newVirtualNodes);
        
        // Add ourselves to the ring
        newRing.addNode(this.address);
        
        // Add active peers to the ring
        if (heartbeatMonitor != null) {
            Map<String, Boolean> activeStatus = heartbeatMonitor.getActiveStatus();
            for (Map.Entry<String, String> entry : peerIdToAddress.entrySet()) {
                String peerId = entry.getKey();
                String peerAddr = entry.getValue();
                if (activeStatus.getOrDefault(peerId, true)) {
                    newRing.addNode(peerAddr);
                }
            }
        } else {
            // Initially, assume all peers are active
            for (String peerAddr : peerIdToAddress.values()) {
                newRing.addNode(peerAddr);
            }
        }
        
        this.ring = newRing;
        System.out.println("[Node-" + nodeId + "] Reconfigured consistent hash ring with " 
                           + newVirtualNodes + " virtual nodes. Total ring slots filled: " + ring.getRingSize());
    }

    public void start() {
        // Start HeartbeatMonitor
        this.heartbeatMonitor = new HeartbeatMonitor(nodeId, peerIdToAddress, ring);
        this.heartbeatMonitor.start();

        try {
            this.serverSocket = new ServerSocket(port);
            System.out.println("[Node-" + nodeId + "] TCP Server started on port " + port);
            
            while (running) {
                Socket clientSocket = serverSocket.accept();
                clientSocket.setTcpNoDelay(true); // Disable Nagle's algorithm for low latency
                clientExecutorPool.submit(new ClientHandler(clientSocket, this));
            }
        } catch (IOException e) {
            if (running) {
                System.err.println("[Node-" + nodeId + "] Server socket exception: " + e.getMessage());
            }
        } finally {
            cleanup();
        }
    }

    public void stop() {
        this.running = false;
        cleanup();
    }

    private void cleanup() {
        if (serverSocket != null && !serverSocket.isClosed()) {
            try {
                serverSocket.close();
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
        clientExecutorPool.shutdown();
        System.out.println("[Node-" + nodeId + "] Cleanly stopped.");
    }

    // Getters
    public String getNodeId() { return nodeId; }
    public String getAddress() { return address; }
    public Store getStore() { return store; }
    public WAL getWal() { return wal; }
    public Replicator getReplicator() { return replicator; }
    public ConsistentHashRing getRing() { return ring; }
    public ConnectionPool getConnectionPool(String peerAddress) { return peerConnectionPools.get(peerAddress); }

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
            KVNode node = new KVNode(nodeId, port, peerIdToAddress);
            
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
