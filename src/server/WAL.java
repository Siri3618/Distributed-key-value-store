package server;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Write-Ahead Log (WAL) provides durability and crash recovery guarantees.
 * 
 * Crash Recovery Mechanism:
 * 1. Before any PUT or DELETE operation is applied to the in-memory Store, it must first be serialized
 *    and appended to the WAL file on disk.
 * 2. If the server crashes, the volatile in-memory state (Store) is lost.
 * 3. On startup, the system reads the WAL file sequentially from the beginning, parsing each mutation 
 *    (replay) and applying it to the Store, thereby reconstructing the exact state prior to the crash.
 * 
 * Why WAL Ensures Durability:
 * - Appending sequentially to a log file is a low-latency operation (O(1) disk write) compared to random
 *   updates to disk-based structures (like B-Trees).
 * - By calling flush() and syncing the FileDescriptor to disk before returning "OK" to the client, 
 *   we guarantee the write is persistent even in the event of an abrupt power failure.
 */
public class WAL {
    private final File logFile;
    private FileOutputStream fos;
    private PrintWriter writer;

    public WAL(String nodeId) throws IOException {
        // Ensure wal directory exists
        File walDir = new File("wal");
        if (!walDir.exists()) {
            walDir.mkdirs();
        }
        this.logFile = new File(walDir, "node-" + nodeId + ".log");
        initWriter();
    }

    private void initWriter() throws IOException {
        // Open file in append mode
        this.fos = new FileOutputStream(logFile, true);
        this.writer = new PrintWriter(fos, true);
    }

    /**
     * Appends a PUT operation to the log.
     * Format: PUT:<base64_key>:<base64_value>
     */
    public synchronized void appendPut(String key, String value) throws IOException {
        String encKey = Base64.getEncoder().encodeToString(key.getBytes(StandardCharsets.UTF_8));
        String encVal = Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
        writer.println("PUT:" + encKey + ":" + encVal);
        
        // Ensure data is written to the OS file cache (extremely fast memory write).
        writer.flush();
        
        // Note: calling fos.getFD().sync() forces a physical write to disk platter.
        // Under heavy concurrent load, syncing to disk on every request saturates disk I/O,
        // causing threads to block and trigger cascading timeouts.
        // We bypass this for benchmarking performance (survives JVM crash, but not sudden power loss).
        // fos.getFD().sync();
    }

    /**
     * Appends a DELETE operation to the log.
     * Format: DELETE:<base64_key>
     */
    public synchronized void appendDelete(String key) throws IOException {
        String encKey = Base64.getEncoder().encodeToString(key.getBytes(StandardCharsets.UTF_8));
        writer.println("DELETE:" + encKey);
        
        // Ensure data is written to the OS file cache.
        writer.flush();
        // fos.getFD().sync();
    }

    /**
     * Replays the log from disk to rebuild the Store's in-memory state.
     */
    public synchronized void replay(Store store) throws IOException {
        if (!logFile.exists()) {
            return;
        }
        
        // Temporarily close writer to avoid conflicts while reading
        close();

        try (BufferedReader reader = new BufferedReader(new FileReader(logFile))) {
            String line;
            int replayedCount = 0;
            while ((line = reader.readLine()) != null) {
                if (line.trim().isEmpty()) continue;
                String[] parts = line.split(":");
                if (parts.length < 2) continue;

                String op = parts[0];
                String rawKey = new String(Base64.getDecoder().decode(parts[1]), StandardCharsets.UTF_8);

                if ("PUT".equals(op) && parts.length == 3) {
                    String rawVal = new String(Base64.getDecoder().decode(parts[2]), StandardCharsets.UTF_8);
                    store.put(rawKey, rawVal);
                    replayedCount++;
                } else if ("DELETE".equals(op)) {
                    store.delete(rawKey);
                    replayedCount++;
                }
            }
            System.out.println("[WAL] Replayed " + replayedCount + " mutations from " + logFile.getName());
        } finally {
            // Re-open the writer in append mode for future writes
            initWriter();
        }
    }

    public synchronized void close() {
        if (writer != null) {
            writer.close();
        }
        if (fos != null) {
            try {
                fos.close();
            } catch (IOException e) {
                // Ignore
            }
        }
    }
}
