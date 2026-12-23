package health;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * HeartbeatMonitor pings every peer every 3 seconds and marks it dead after 3 missed pings in a row.
 *
 * The result is only a hint: requests skip dead peers unless they need them to reach a quorum, and hinted
 * handoff waits until a peer is back. Correctness never depends on it, because a slow or partitioned peer can look dead while it is
 * running, and nodes can disagree about who is alive. Only the quorums decide whether a request succeeds.
 *
 * For the same reason a dead peer keeps its place on the hash ring. It still owns its data, and handing
 * its keys to a node that does not have them would make them unreadable.
 */
public class HeartbeatMonitor {
    private static final int PING_INTERVAL_SECONDS = 3;
    private static final int PING_TIMEOUT_MS = 2000;
    private static final int MISSED_PINGS_UNTIL_DEAD = 3;

    private final Map<String, String> peers; // Map of NodeId -> "host:port" (e.g., "node-2" -> "localhost:8002")
    private final Map<String, Integer> failureCount = new HashMap<>(); // only used by the scheduler thread
    private final Set<String> deadPeers = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService scheduler;

    public HeartbeatMonitor(String currentNodeId, Map<String, String> peers) {
        this.peers = peers;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "HeartbeatMonitor-" + currentNodeId);
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::checkPeers, 0, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    public void shutdown() {
        scheduler.shutdown();
    }

    /** Peers count as alive until they have missed enough pings. */
    public boolean isAlive(String peerId) {
        return !deadPeers.contains(peerId);
    }

    private void checkPeers() {
        for (Map.Entry<String, String> peer : peers.entrySet()) {
            String peerId = peer.getKey();
            if (sendPing(peer.getValue())) {
                failureCount.put(peerId, 0);
                if (deadPeers.remove(peerId)) {
                    System.out.println("[Heartbeat] Peer " + peerId + " recovered.");
                }
            } else {
                int missed = failureCount.merge(peerId, 1, Integer::sum);
                if (missed >= MISSED_PINGS_UNTIL_DEAD && deadPeers.add(peerId)) {
                    System.err.println("[Heartbeat] Peer " + peerId + " missed " + missed + " heartbeats in a row. Marking DEAD.");
                }
            }
        }
    }

    private boolean sendPing(String address) {
        String[] hostPort = address.split(":");
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(hostPort[0], Integer.parseInt(hostPort[1])), PING_TIMEOUT_MS);
            socket.setSoTimeout(PING_TIMEOUT_MS);
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
            out.println("PING");
            return "PONG".equals(in.readLine());
        } catch (IOException e) {
            return false;
        }
    }
}
