package server;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.zip.CRC32;

/**
 * Write-Ahead Log (WAL) provides crash recovery.
 *
 * Every PUT or DELETE is appended here before it is applied to the in-memory Store. On startup the log
 * is replayed from the beginning to rebuild the Store.
 *
 * Record format, one per line, where key, value and nodeId are Base64:
 *   crc32:PUT:timestamp:nodeId:key:value
 *   crc32:DELETE:timestamp:nodeId:key
 * Logs from older versions of this project, without timestamps or crc32, are still readable. Their records
 * get their line number as timestamp, so later lines win among them and any new write beats them.
 *
 * Recovery rules:
 * - A last record with no newline is a "torn" write: the process died part-way through the append, so
 *   the client was never told OK. It is cut off, otherwise the next append would be glued onto it.
 * - A complete record that does not match its checksum means acknowledged data was damaged. Skipping it
 *   would silently lose or resurrect a value, so startup fails with the position instead.
 *
 * Durability: a record is handed to the operating system before the client gets OK, so it survives a
 * crash of this process. It is NOT fsynced, so a power failure or OS crash can lose recent writes.
 */
public class WAL {
    private final File logFile;
    private final RandomAccessFile file;
    private long length; // end of the last complete record
    private boolean failed = false;

    public WAL(File walDir, String nodeId) throws IOException {
        if (!walDir.isDirectory() && !walDir.mkdirs()) {
            throw new IOException("Cannot create WAL directory " + walDir);
        }
        this.logFile = new File(walDir, "node-" + nodeId + ".log");
        this.file = new RandomAccessFile(logFile, "rw");
        this.length = file.length();
    }

    public void append(String key, VersionedValue value) throws IOException {
        String version = value.timestamp() + ":" + encode(value.nodeId()) + ":" + encode(key);
        append(value.isDeleted() ? "DELETE:" + version : "PUT:" + version + ":" + encode(value.value()));
    }

    private synchronized void append(String body) throws IOException {
        if (failed) {
            throw new IOException("WAL is unusable after an earlier write failure");
        }
        byte[] record = (checksum(body) + ":" + body + "\n").getBytes(StandardCharsets.US_ASCII);
        try {
            file.seek(length);
            file.write(record);
            length += record.length;
        } catch (IOException e) {
            // e.g. disk full: remove the partial record so that later records stay readable
            try {
                file.setLength(length);
            } catch (IOException e2) {
                failed = true;
                e.addSuppressed(e2);
            }
            throw e;
        }
    }

    /**
     * Replays the log to rebuild the Store, and cuts off a torn last record.
     * Must be called once, before the first append.
     */
    public synchronized void replay(Store store) throws IOException {
        long goodEnd = 0;
        int replayedCount = 0;

        try (InputStream in = new BufferedInputStream(new FileInputStream(logFile))) {
            ByteArrayOutputStream line = new ByteArrayOutputStream();
            int b;
            while ((b = in.read()) != -1) {
                if (b != '\n') {
                    line.write(b);
                    continue;
                }
                String record = line.toString(StandardCharsets.US_ASCII);
                if (!record.isBlank()) {
                    if (!apply(record.stripTrailing(), replayedCount + 1, store)) {
                        close();
                        throw new IOException("Corrupt WAL record at byte " + goodEnd + " of " + logFile);
                    }
                    replayedCount++;
                }
                goodEnd += line.size() + 1;
                line.reset();
            }
        }

        if (goodEnd < length) {
            System.err.println("[WAL] Discarding incomplete last record (" + (length - goodEnd) + " bytes) from "
                               + logFile.getName());
            file.setLength(goodEnd);
            length = goodEnd;
        }
        System.out.println("[WAL] Replayed " + replayedCount + " mutations from " + logFile.getName());
    }

    /** Applies one record to the store. Returns false if the record is damaged. */
    private static boolean apply(String record, int lineNumber, Store store) {
        String body = record;
        boolean oldFormat = record.startsWith("PUT:") || record.startsWith("DELETE:");
        if (!oldFormat) {
            int separator = record.indexOf(':');
            if (separator < 0) return false;
            body = record.substring(separator + 1);
            if (!checksum(body).equals(record.substring(0, separator))) return false;
        }

        String[] parts = body.split(":", -1);
        try {
            if (parts[0].equals("PUT") && parts.length == 5) {
                store.apply(decode(parts[3]), new VersionedValue(Long.parseLong(parts[1]), decode(parts[2]), decode(parts[4])));
                return true;
            }
            if (parts[0].equals("DELETE") && parts.length == 4) {
                store.apply(decode(parts[3]), new VersionedValue(Long.parseLong(parts[1]), decode(parts[2]), null));
                return true;
            }
            if (parts[0].equals("PUT") && parts.length == 3) { // older version
                store.apply(decode(parts[1]), new VersionedValue(lineNumber, "", decode(parts[2])));
                return true;
            }
            if (parts[0].equals("DELETE") && parts.length == 2) { // older version
                store.apply(decode(parts[1]), new VersionedValue(lineNumber, "", null));
                return true;
            }
        } catch (IllegalArgumentException e) {
            // Not a valid number or not valid Base64
        }
        return false;
    }

    private static String checksum(String body) {
        CRC32 crc = new CRC32();
        crc.update(body.getBytes(StandardCharsets.US_ASCII));
        return String.format("%08x", crc.getValue());
    }

    private static String encode(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String base64) {
        return new String(Base64.getDecoder().decode(base64), StandardCharsets.UTF_8);
    }

    public synchronized void close() {
        failed = true; // no appends after close
        try {
            file.close();
        } catch (IOException e) {
            // Ignore
        }
    }
}
