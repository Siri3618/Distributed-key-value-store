package server;

import hashing.ConsistentHashRing;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

/**
 * ClientHandler processes individual client TCP connections.
 * It parses commands and implements key-based routing, proxying, and replication.
 */
public class ClientHandler implements Runnable {
    private final Socket socket;
    private final KVNode localNode;

    public ClientHandler(Socket socket, KVNode localNode) {
        this.socket = socket;
        this.localNode = localNode;
    }

    @Override
    public void run() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
             PrintWriter out = new PrintWriter(socket.getOutputStream(), true)) {

            String line;
            while ((line = in.readLine()) != null) {
                if (line.trim().isEmpty()) continue;
                String response = handleCommand(line.trim());
                out.println(response);
            }
        } catch (Exception e) {
            // Client disconnected or connection timeout
        } finally {
            try {
                socket.close();
            } catch (Exception e) {
                // Ignore
            }
        }
    }

    private String handleCommand(String commandLine) {
        String[] tokens = commandLine.split(" ", 2);
        if (tokens.length == 0) return "ERROR Empty command";
        String cmd = tokens[0].toUpperCase();

        switch (cmd) {
            case "PING":
                return "PONG";

            case "PUT": {
                if (tokens.length < 2) return "ERROR Usage: PUT key value";
                String[] keyVal = tokens[1].split(" ", 2);
                if (keyVal.length < 2) return "ERROR Usage: PUT key value";
                String key = keyVal[0];
                String val = keyVal[1];

                // Route request based on consistent hashing ring
                String responsibleNode = localNode.getRing().getNodeForKey(key);
                if (responsibleNode == null) return "ERROR Ring empty";

                if (responsibleNode.equals(localNode.getAddress())) {
                    // Local write: Append to WAL, then write to Store
                    try {
                        localNode.getWal().appendPut(key, val);
                        localNode.getStore().put(key, val);
                        // Replicate to peers in background
                        localNode.getReplicator().replicatePut(key, val);
                        return "OK";
                    } catch (Exception e) {
                        return "ERROR Write failed: " + e.getMessage();
                    }
                } else {
                    // Forward request to the responsible node with PROXY_PUT
                    return forwardToNode(responsibleNode, "PROXY_PUT " + tokens[1]);
                }
            }

            case "PROXY_PUT": {
                if (tokens.length < 2) return "ERROR Usage: PROXY_PUT key value";
                String[] keyVal = tokens[1].split(" ", 2);
                if (keyVal.length < 2) return "ERROR Usage: PROXY_PUT key value";
                String key = keyVal[0];
                String val = keyVal[1];
                try {
                    localNode.getWal().appendPut(key, val);
                    localNode.getStore().put(key, val);
                    localNode.getReplicator().replicatePut(key, val);
                    return "OK";
                } catch (Exception e) {
                    return "ERROR Write failed: " + e.getMessage();
                }
            }

            case "GET": {
                if (tokens.length < 2) return "ERROR Usage: GET key";
                String key = tokens[1];

                String responsibleNode = localNode.getRing().getNodeForKey(key);
                if (responsibleNode == null) return "ERROR Ring empty";

                if (responsibleNode.equals(localNode.getAddress())) {
                    String val = localNode.getStore().get(key);
                    if (val == null) {
                        return "NOT_FOUND";
                    }
                    return "VALUE " + val;
                } else {
                    // Forward request to the responsible node with PROXY_GET
                    return forwardToNode(responsibleNode, "PROXY_GET " + key);
                }
            }

            case "PROXY_GET": {
                if (tokens.length < 2) return "ERROR Usage: PROXY_GET key";
                String key = tokens[1];
                String val = localNode.getStore().get(key);
                if (val == null) {
                    return "NOT_FOUND";
                }
                return "VALUE " + val;
            }

            case "DELETE": {
                if (tokens.length < 2) return "ERROR Usage: DELETE key";
                String key = tokens[1];

                String responsibleNode = localNode.getRing().getNodeForKey(key);
                if (responsibleNode == null) return "ERROR Ring empty";

                if (responsibleNode.equals(localNode.getAddress())) {
                    try {
                        localNode.getWal().appendDelete(key);
                        boolean deleted = localNode.getStore().delete(key);
                        localNode.getReplicator().replicateDelete(key);
                        return deleted ? "OK" : "NOT_FOUND";
                    } catch (Exception e) {
                        return "ERROR Delete failed: " + e.getMessage();
                    }
                } else {
                    // Forward request to the responsible node with PROXY_DELETE
                    return forwardToNode(responsibleNode, "PROXY_DELETE " + key);
                }
            }

            case "PROXY_DELETE": {
                if (tokens.length < 2) return "ERROR Usage: PROXY_DELETE key";
                String key = tokens[1];
                try {
                    localNode.getWal().appendDelete(key);
                    boolean deleted = localNode.getStore().delete(key);
                    localNode.getReplicator().replicateDelete(key);
                    return deleted ? "OK" : "NOT_FOUND";
                } catch (Exception e) {
                    return "ERROR Delete failed: " + e.getMessage();
                }
            }

            case "REPLICATE": {
                // Internal replication command: bypasses consistent hashing check
                if (tokens.length < 2) return "ERROR Usage: REPLICATE key value";
                String[] keyVal = tokens[1].split(" ", 2);
                if (keyVal.length < 2) return "ERROR Usage: REPLICATE key value";
                String key = keyVal[0];
                String val = keyVal[1];

                try {
                    localNode.getWal().appendPut(key, val);
                    localNode.getStore().put(key, val);
                    return "OK";
                } catch (Exception e) {
                    return "ERROR Replication failed: " + e.getMessage();
                }
            }

            case "REPLICATE_DELETE": {
                if (tokens.length < 2) return "ERROR Usage: REPLICATE_DELETE key";
                String key = tokens[1];

                try {
                    localNode.getWal().appendDelete(key);
                    localNode.getStore().delete(key);
                    return "OK";
                } catch (Exception e) {
                    return "ERROR Replication delete failed: " + e.getMessage();
                }
            }

            case "CONFIG_RING": {
                // Dynamic configuration of virtual nodes count on this ring (primarily for benchmarking)
                if (tokens.length < 2) return "ERROR Usage: CONFIG_RING <virtual_nodes>";
                try {
                    int vnodes = Integer.parseInt(tokens[1]);
                    localNode.reconfigureRing(vnodes);
                    return "OK";
                } catch (Exception e) {
                    return "ERROR " + e.getMessage();
                }
            }

            default:
                return "ERROR Unknown command";
        }
    }

    private String forwardToNode(String targetAddress, String command) {
        ConnectionPool pool = localNode.getConnectionPool(targetAddress);
        if (pool == null) return "ERROR Connection pool not found for " + targetAddress;

        PeerConnection conn = null;
        try {
            conn = pool.borrowConnection();
            conn.out.println(command);
            String response = conn.in.readLine();
            if (response == null) {
                throw new java.io.IOException("Connection closed by peer");
            }
            pool.returnConnection(conn);
            return response;
        } catch (Exception e) {
            if (conn != null) {
                pool.invalidateConnection(conn);
            }
            return "ERROR Forward proxy failure to " + targetAddress + ": " + e.getMessage();
        }
    }
}
