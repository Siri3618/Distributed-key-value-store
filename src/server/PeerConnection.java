package server;

import java.io.BufferedReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.InetSocketAddress;
import java.net.Socket;

/** One TCP connection to a peer. Used by one thread at a time. */
class PeerConnection implements AutoCloseable {
    private static final int TIMEOUT_MS = 2000;

    private final Socket socket = new Socket();
    private final PrintWriter out;
    private final BufferedReader in;

    PeerConnection(String host, int port) throws IOException {
        try {
            socket.connect(new InetSocketAddress(host, port), TIMEOUT_MS);
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(TIMEOUT_MS);
            out = new PrintWriter(socket.getOutputStream(), true);
            in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
        } catch (IOException e) {
            close();
            throw e;
        }
    }

    String exchange(String command) throws IOException {
        out.println(command);
        String response = in.readLine();
        if (response == null) {
            throw new EOFException("Connection closed by peer");
        }
        return response;
    }

    @Override
    public void close() {
        try {
            socket.close();
        } catch (IOException e) {
            // Ignore
        }
    }
}
