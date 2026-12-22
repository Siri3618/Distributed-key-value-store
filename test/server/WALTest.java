package server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WALTest {
    @TempDir
    File dir;

    private Path logFile() {
        return dir.toPath().resolve("node-n1.log");
    }

    /** Opens the log as a starting node would, runs the action, and closes it. Returns the replayed data. */
    private Store reopen(WalAction action) throws IOException {
        Store store = new Store();
        WAL wal = new WAL(dir, "n1");
        try {
            wal.replay(store);
            action.run(wal);
        } finally {
            wal.close();
        }
        return store;
    }

    private long clock = 1_000_000;

    /** Appends a write with the next version. A null value means delete. */
    private void put(WAL wal, String key, String value) throws IOException {
        wal.append(key, new VersionedValue(clock++, "n1", value));
    }

    private static String valueOf(Store store, String key) {
        VersionedValue stored = store.get(key);
        return stored == null ? null : stored.value();
    }

    private Store reopen() throws IOException {
        return reopen(wal -> { });
    }

    private interface WalAction {
        void run(WAL wal) throws IOException;
    }

    @Test
    void replayRestoresPutsAndDeletes() throws IOException {
        reopen(wal -> {
            put(wal, "a", "1");
            put(wal, "b", "text with spaces: and \n newline, \u0c24\u0c46\u0c32\u0c41\u0c17\u0c41");
            put(wal, "a", "2");
            put(wal, "c", "gone");
            put(wal, "c", null);
        });
        Store store = reopen();
        assertEquals("2", valueOf(store, "a"));
        assertEquals("text with spaces: and \n newline, \u0c24\u0c46\u0c32\u0c41\u0c17\u0c41", valueOf(store, "b"));
        assertNull(valueOf(store, "c"));
        assertTrue(store.get("c").isDeleted(), "tombstone must survive a restart");
    }

    @Test
    void crashAtAnyByteOfTheLastRecordLosesOnlyThatRecord() throws IOException {
        reopen(wal -> put(wal, "first", "safe"));
        int firstLength = (int) Files.size(logFile());
        reopen(wal -> put(wal, "second", "torn"));
        byte[] full = Files.readAllBytes(logFile());

        for (int cut = firstLength; cut < full.length; cut++) {
            Files.write(logFile(), Arrays.copyOf(full, cut));

            Store recovered = reopen(wal -> put(wal, "later", "kept"));
            assertEquals("safe", valueOf(recovered, "first"), "cut at " + cut);
            assertNull(valueOf(recovered, "second"), "cut at " + cut);

            // The write made after recovery must survive the next restart too
            Store restarted = reopen();
            assertEquals("kept", valueOf(restarted, "later"), "cut at " + cut);
            assertEquals(2, restarted.snapshot().size(), "cut at " + cut);
        }
    }

    @Test
    void damagedRecordStopsStartupInsteadOfReturningWrongData() throws IOException {
        reopen(wal -> {
            put(wal, "a", "1");
            put(wal, "b", "2");
        });
        byte[] bytes = Files.readAllBytes(logFile());
        bytes[30] ^= 1; // one flipped bit in the first record
        Files.write(logFile(), bytes);

        IOException error = assertThrows(IOException.class, this::reopen);
        assertTrue(error.getMessage().contains("Corrupt WAL record at byte 0"), error.getMessage());
    }

    @Test
    void readsLogsFromOlderVersions() throws IOException {
        // a=1, b=1, b=2, delete a; no versions or checksums, and with Windows line endings as the old version wrote them
        Files.writeString(logFile(), "PUT:YQ==:MQ==\r\nPUT:Yg==:MQ==\r\nPUT:Yg==:Mg==\r\nDELETE:YQ==\r\n");
        reopen(wal -> put(wal, "c", "3"));
        Store store = reopen();
        assertNull(valueOf(store, "a"));
        assertEquals("2", valueOf(store, "b"));
        assertEquals("3", valueOf(store, "c"));
    }

    @Test
    void appendAfterCloseFailsLoudly() throws IOException {
        WAL wal = new WAL(dir, "n1");
        wal.close();
        assertThrows(IOException.class, () -> put(wal, "a", "1"));
    }
}
