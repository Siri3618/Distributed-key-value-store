package health;

import hashing.ConsistentHashRing;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * HeartbeatMonitor performs periodic health checks on peer nodes.
 * 
 * Simplified Leader/Coordinator Election:
 * - Raft/Paxos consensus is complex, requiring term counts, voting phases, log entry matching, and split-brain resolution.
 * - For a lightweight, simplified alternative, we use "lowest active node-id as coordinator".
 * - Every node maintains a list of peers and their active/inactive status.
 * - The active node with lexicographically lowest ID (e.g. "node-1" < "node-2") becomes the coordinator.
 * - This requires no voting phases, but assumes static knowledge of membership. It works perfectly for 
 *   simple cluster status reporting and partition recoveries in controlled clusters.
 */
public class HeartbeatMonitor {
    private final String currentNodeId;
    private final Map<String, String> peers; // Map of NodeId -> "host:port" (e.g., "node-2" -> "localhost:8002")
    private final ConsistentHashRing ring;
    private final Map<String, Integer> failureCount = new HashMap<>();
    private final Map<String, Boolean> activeStatus = new HashMap<>();
    private final ScheduledExecutorService scheduler;
    private String currentCoordinatorId = "";

    public HeartbeatMonitor(String currentNodeId, Map<String, String> peers, ConsistentHashRing ring) {
        this.currentNodeId = currentNodeId;
        this.peers = peers;
        this.ring = ring;

        for (String peerId : peers.keySet()) {
            failureCount.put(peerId, 0);
            activeStatus.put(peerId, true); // Initially assume peers are healthy
        }
        
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "HeartbeatMonitor-" + currentNodeId);
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkPeers, 0, 3, TimeUnit.SECONDS);
    }

    public void shutdown() {
        scheduler.shutdown();
    }

    private synchronized void checkPeers() {
        boolean statusChanged = false;

        for (Map.Entry<String, String> entry : peers.entrySet()) {
            String peerId = entry.getKey();
            String address = entry.getValue();
            boolean wasActive = activeStatus.getOrDefault(peerId, true);
            boolean currentlyHealthy = sendPing(address);

            if (currentlyHealthy) {
                failureCount.put(peerId, 0);
                if (!wasActive) {
                    System.out.println("[Heartbeat] Peer " + peerId + " recovered! Re-adding to ring.");
                    activeStatus.put(peerId, true);
                    ring.addNode(address); // Re-add back to the hash ring
                    statusChanged = true;
                }
            } else {
                int newFailCount = failureCount.get(peerId) + 1;
                failureCount.put(peerId, newFailCount);
                if (newFailCount >= 3 && wasActive) {
                    System.err.println("[Heartbeat] Peer " + peerId + " missed 3 consecutive heartbeats! Marking DEAD.");
                    activeStatus.put(peerId, false);
                    ring.removeNode(address); // Remove node from ring so keys remap to healthy nodes
                    statusChanged = true;
                }
            }
        }

        // Re-evaluate leader/coordinator election
        String newCoordinator = determineCoordinator();
        if (!newCoordinator.equals(currentCoordinatorId) || statusChanged) {
            currentCoordinatorId = newCoordinator;
            if (currentNodeId.equals(currentCoordinatorId)) {
                System.out.println("[Heartbeat] I (" + currentNodeId + ") am the cluster COORDINATOR.");
            } else {
                System.out.println("[Heartbeat] Current cluster coordinator is: " + currentCoordinatorId);
            }
        }
    }

    private boolean sendPing(String address) {
        String[] hostPort = address.split(":");
        if (hostPort.length != 2) return false;
        
        String host = hostPort[0];
        int port = Integer.parseInt(hostPort[1]);

        try (Socket socket = new Socket(host, port);
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
             BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            
            socket.setSoTimeout(5000); // 5-second timeout
            out.println("PING");
            String response = in.readLine();
            return "PONG".equals(response);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Finds the lexicographically lowest node ID that is currently active.
     */
    private String determineCoordinator() {
        String lowestActiveId = currentNodeId; // Start with ourselves
        
        for (Map.Entry<String, Boolean> entry : activeStatus.entrySet()) {
            String peerId = entry.getKey();
            boolean isActive = entry.getValue();
            if (isActive) {
                if (peerId.compareTo(lowestActiveId) < 0) {
                    lowestActiveId = peerId;
                }
            }
        }
        return lowestActiveId;
    }

    public synchronized Map<String, Boolean> getActiveStatus() {
        return new HashMap<>(activeStatus);
    }
}
