package server;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;

/**
 * ClientHandler serves one TCP connection, from a client or from another node.
 * It parses commands; the replication logic is in Coordinator.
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
                if (line.isBlank()) continue;
                out.println(handleCommand(line));
            }
        } catch (IOException e) {
            // Client disconnected
        } finally {
            try {
                socket.close();
            } catch (IOException e) {
                // Ignore
            }
        }
    }

    private String handleCommand(String line) {
        String[] tokens = line.split(" ", 2);
        String command = tokens[0].toUpperCase();
        String arguments = tokens.length == 2 ? tokens[1] : "";
        try {
            switch (command) {
                // Commands for clients
                case "PING":
                    return "PONG";
                case "PUT": {
                    String[] keyVal = arguments.trim().split(" ", 2);
                    if (keyVal.length < 2) return "ERROR Usage: PUT key value";
                    localNode.getCoordinator().put(keyVal[0], keyVal[1]);
                    return "OK";
                }
                case "GET": {
                    String key = arguments.trim();
                    if (!isValidKey(key)) return "ERROR Usage: GET key";
                    String value = localNode.getCoordinator().get(key);
                    return value == null ? "NOT_FOUND" : "VALUE " + value;
                }
                case "DELETE": {
                    String key = arguments.trim();
                    if (!isValidKey(key)) return "ERROR Usage: DELETE key";
                    return localNode.getCoordinator().delete(key) ? "OK" : "NOT_FOUND";
                }

                // Commands between nodes, see ReplicaClient. They act on this node's own copy only.
                case "REPLICA_PUT": {
                    String[] parts = arguments.split(" ", 4);
                    if (parts.length < 4) return "ERROR Usage: REPLICA_PUT timestamp nodeId key value";
                    return applyWrite(parts[2], new VersionedValue(Long.parseLong(parts[0]), parts[1], parts[3]));
                }
                case "REPLICA_DELETE": {
                    String[] parts = arguments.split(" ", 3);
                    if (parts.length < 3) return "ERROR Usage: REPLICA_DELETE timestamp nodeId key";
                    return applyWrite(parts[2], new VersionedValue(Long.parseLong(parts[0]), parts[1], null));
                }
                case "REPLICA_GET": {
                    VersionedValue stored = localNode.getStore().get(arguments);
                    if (stored == null) return "NOT_FOUND";
                    String version = stored.timestamp() + " " + stored.nodeId();
                    return stored.isDeleted() ? "DELETED " + version : "VALUE " + version + " " + stored.value();
                }
                default:
                    return "ERROR Unknown command";
            }
        } catch (IOException | RuntimeException e) {
            return "ERROR " + e.getMessage();
        }
    }

    private static boolean isValidKey(String key) {
        return !key.isEmpty() && !key.contains(" ");
    }

    private String applyWrite(String key, VersionedValue value) throws IOException {
        long newerTimestamp = localNode.applyWrite(key, value);
        return newerTimestamp == 0 ? "OK" : "STALE " + newerTimestamp;
    }
}
