package server;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** Sends commands to one peer over a limited number of reusable connections. */
class ConnectionPool {
    private static final int BORROW_TIMEOUT_MS = 2000;

    private final String host;
    private final int port;
    private final Queue<PeerConnection> idle = new ConcurrentLinkedQueue<>();
    private final Semaphore permits;
    private volatile boolean closed = false;

    ConnectionPool(String host, int port, int maxConnections) {
        this.host = host;
        this.port = port;
        this.permits = new Semaphore(maxConnections, true); // true for FIFO fairness
    }

    /**
     * Sends a command and returns the response line. The command may be delivered twice, so it must be
     * safe to repeat.
     */
    String request(String command) throws IOException {
        try {
            if (!permits.tryAcquire(BORROW_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                throw new IOException("All connections to the peer are busy");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a connection");
        }

        try {
            PeerConnection reused = idle.poll();
            if (reused != null) {
                try {
                    return exchange(reused, command);
                } catch (SocketTimeoutException e) {
                    throw e; // The peer is hanging, a new connection would hang too
                } catch (IOException e) {
                    // The peer probably restarted since this connection was last used, which breaks all idle
                    // connections. Drop them and try once with a new one.
                    closeIdleConnections();
                }
            }
            return exchange(new PeerConnection(host, port), command);
        } finally {
            permits.release();
        }
    }

    private String exchange(PeerConnection connection, String command) throws IOException {
        String response;
        try {
            response = connection.exchange(command);
        } catch (IOException e) {
            connection.close();
            throw e;
        }
        idle.offer(connection);
        if (closed) {
            closeIdleConnections();
        }
        return response;
    }

    private void closeIdleConnections() {
        PeerConnection connection;
        while ((connection = idle.poll()) != null) {
            connection.close();
        }
    }

    void close() {
        closed = true;
        closeIdleConnections();
    }
}
