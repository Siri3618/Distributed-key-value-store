package server;

import java.io.IOException;

/**
 * Reads and writes the copy of a key held by another node.
 *
 * Node-to-node protocol, handled by ClientHandler on the other side:
 *   REPLICA_PUT timestamp nodeId key value  -> OK, or STALE timestamp if the replica has a newer version
 *   REPLICA_DELETE timestamp nodeId key     -> same
 *   REPLICA_GET key                         -> VALUE timestamp nodeId value, DELETED timestamp nodeId, or NOT_FOUND
 */
class ReplicaClient {
    private static final int MAX_CONNECTIONS = 10;

    private final ConnectionPool pool;

    ReplicaClient(String address) {
        String[] hostPort = address.split(":");
        if (hostPort.length != 2) {
            throw new IllegalArgumentException("Peer address must be host:port, got " + address);
        }
        this.pool = new ConnectionPool(hostPort[0], Integer.parseInt(hostPort[1]), MAX_CONNECTIONS);
    }

    /** Returns 0 if the replica now holds this version, or the timestamp of the newer one it already had. */
    long write(String key, VersionedValue value) throws IOException {
        String version = value.timestamp() + " " + value.nodeId() + " " + key;
        String response = pool.request(value.isDeleted()
            ? "REPLICA_DELETE " + version
            : "REPLICA_PUT " + version + " " + value.value());
        if (response.equals("OK")) {
            return 0;
        }
        if (response.startsWith("STALE ")) {
            return Long.parseLong(response.substring("STALE ".length()));
        }
        throw new IOException("Replica answered: " + response);
    }

    /** Returns the replica's version, which may be a tombstone, or null if it has none. */
    VersionedValue read(String key) throws IOException {
        String response = pool.request("REPLICA_GET " + key);
        String[] parts = response.split(" ", 4);
        if (parts[0].equals("VALUE") && parts.length == 4) {
            return new VersionedValue(Long.parseLong(parts[1]), parts[2], parts[3]);
        }
        if (parts[0].equals("DELETED") && parts.length == 3) {
            return new VersionedValue(Long.parseLong(parts[1]), parts[2], null);
        }
        if (response.equals("NOT_FOUND")) {
            return null;
        }
        throw new IOException("Replica answered: " + response);
    }

    void close() {
        pool.close();
    }
}
