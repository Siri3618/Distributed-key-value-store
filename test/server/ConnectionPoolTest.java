package server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(20)
class ConnectionPoolTest {

    @Test
    void requestSucceedsAfterPeerClosedTheIdleConnection() throws Exception {
        try (ServerSocket peer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            // A peer that answers one command per connection and then hangs up, as if it had restarted
            Thread.ofVirtual().start(() -> {
                try {
                    while (true) {
                        try (Socket socket = peer.accept()) {
                            new BufferedReader(new InputStreamReader(socket.getInputStream())).readLine();
                            socket.getOutputStream().write("PONG\n".getBytes());
                        }
                    }
                } catch (IOException e) {
                    // Test finished
                }
            });
            ConnectionPool pool = new ConnectionPool("127.0.0.1", peer.getLocalPort(), 1);
            for (int i = 0; i < 5; i++) {
                assertEquals("PONG", pool.request("PING"));
            }
            pool.close();
        }
    }
}
