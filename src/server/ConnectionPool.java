package server;

import java.io.IOException;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;

public class ConnectionPool {
    private final String host;
    private final int port;
    private final BlockingQueue<PeerConnection> pool = new LinkedBlockingQueue<>();
    private final Semaphore semaphore;

    public ConnectionPool(String host, int port, int maxConnections) {
        this.host = host;
        this.port = port;
        this.semaphore = new Semaphore(maxConnections, true); // true for FIFO fairness
    }

    public PeerConnection borrowConnection() throws IOException {
        try {
            semaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while borrowing connection");
        }

        PeerConnection conn = pool.poll();
        if (conn != null) {
            if (conn.socket.isClosed() || !conn.socket.isConnected()) {
                invalidateConnection(conn);
                return borrowConnection(); // Try again (will re-acquire semaphore internally)
            }
            return conn;
        }

        try {
            return new PeerConnection(host, port);
        } catch (IOException e) {
            semaphore.release();
            throw e;
        }
    }

    public void returnConnection(PeerConnection conn) {
        if (conn != null) {
            pool.offer(conn);
            semaphore.release();
        }
    }

    public void invalidateConnection(PeerConnection conn) {
        if (conn != null) {
            try { conn.close(); } catch (Exception e) {}
            semaphore.release();
        }
    }

    public void shutdown() {
        PeerConnection conn;
        while ((conn = pool.poll()) != null) {
            try { conn.close(); } catch (Exception e) {}
        }
    }
}
