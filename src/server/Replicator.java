package server;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Replicator handles data replication to peer nodes.
 * 
 * Eventually Consistent vs Strongly Consistent Tradeoff:
 * 1. Strongly Consistent (e.g., Consensus protocols like Raft/Paxos, or Sync Quorum W + R > N):
 *    - Guarantee: A read is guaranteed to return the latest written value.
 *    - Cost: High write latency (waits for multiple round-trips over the network) and reduced availability.
 *      If a network partition occurs and quorum cannot be formed, the system cannot accept writes/reads.
 * 2. Eventually Consistent (Simplified background/non-blocking replication):
 *    - Guarantee: All replicas will eventually converge to the same state in the absence of new updates.
 *    - Benefit: Ultra-low write latency (client receives ACK immediately after local write) and high availability
 *      (nodes can accept writes even if peers are temporarily offline).
 *    - Cost: Temporary "stale reads" where clients querying different nodes might receive older values
 *      until replication propagates.
 */
public class Replicator {
    private final String currentNodeId;
    private final List<String> peers; // Hostname:Port strings (e.g., "localhost:8002")
    private final ExecutorService replicationExecutor;
    private final java.util.Map<String, Socket> peerSockets = new java.util.HashMap<>();
    private final java.util.Map<String, PrintWriter> peerWriters = new java.util.HashMap<>();
    private final java.util.Map<String, BufferedReader> peerReaders = new java.util.HashMap<>();

    public Replicator(String currentNodeId, List<String> peers) {
        this.currentNodeId = currentNodeId;
        this.peers = peers;
        // Single thread pool ensures replication tasks are processed in strict sequential FIFO order per node
        this.replicationExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "Replicator-" + currentNodeId);
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Queues a PUT replication task to all peers.
     */
    public void replicatePut(String key, String value) {
        for (String peer : peers) {
            replicationExecutor.submit(() -> sendReplicationCommand(peer, "REPLICATE " + key + " " + value));
        }
    }

    /**
     * Queues a DELETE replication task to all peers.
     */
    public void replicateDelete(String key) {
        for (String peer : peers) {
            replicationExecutor.submit(() -> sendReplicationCommand(peer, "REPLICATE_DELETE " + key));
        }
    }

    private void sendReplicationCommand(String peer, String command) {
        String[] hostPort = peer.split(":");
        if (hostPort.length != 2) return;
        
        String host = hostPort[0];
        int port = Integer.parseInt(hostPort[1]);

        try {
            Socket socket = peerSockets.get(peer);
            PrintWriter out = peerWriters.get(peer);
            BufferedReader in = peerReaders.get(peer);

            if (socket == null || socket.isClosed() || !socket.isConnected()) {
                closePeerConnection(peer);
                
                socket = new Socket(host, port);
                socket.setTcpNoDelay(true);
                socket.setSoTimeout(5000);
                out = new PrintWriter(socket.getOutputStream(), true);
                in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                
                peerSockets.put(peer, socket);
                peerWriters.put(peer, out);
                peerReaders.put(peer, in);
            }

            out.println(command);
            String response = in.readLine();
            if (response == null) {
                throw new java.io.IOException("Connection closed by peer");
            }
            if (!"OK".equals(response)) {
                System.err.println("[Replicator] Replicating to " + peer + " returned unexpected response: " + response);
            }
        } catch (Exception e) {
            closePeerConnection(peer);
            // Under eventual consistency, we log and proceed.
            // Known limitation: the write is dropped, so the peer keeps a stale value until the key is written again.
            System.err.println("[Replicator] Failed to replicate to peer " + peer + " (Node may be down): " + e.getMessage());
        }
    }

    private void closePeerConnection(String peer) {
        Socket s = peerSockets.remove(peer);
        PrintWriter w = peerWriters.remove(peer);
        BufferedReader r = peerReaders.remove(peer);
        try { if (r != null) r.close(); } catch (Exception e) {}
        try { if (w != null) w.close(); } catch (Exception e) {}
        try { if (s != null) s.close(); } catch (Exception e) {}
    }

    public void shutdown() {
        replicationExecutor.shutdown();
        for (String peer : new java.util.ArrayList<>(peerSockets.keySet())) {
            closePeerConnection(peer);
        }
    }
}
