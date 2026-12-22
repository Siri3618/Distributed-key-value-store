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

    private Store reopen() throws IOException {
        return reopen(wal -> { });
    }

    private interface WalAction {
        void run(WAL wal) throws IOException;
    }

    @Test
    void replayRestoresPutsAndDeletes() throws IOException {
        reopen(wal -> {
            wal.appendPut("a", "1");
            wal.appendPut("b", "text with spaces: and \n newline, \u0c24\u0c46\u0c32\u0c41\u0c17\u0c41");
            wal.appendPut("a", "2");
            wal.appendPut("c", "gone");
            wal.appendDelete("c");
        });
        Store store = reopen();
        assertEquals("2", store.get("a"));
        assertEquals("text with spaces: and \n newline, \u0c24\u0c46\u0c32\u0c41\u0c17\u0c41", store.get("b"));
        assertNull(store.get("c"));
        assertEquals(2, store.size());
    }

    @Test
    void crashAtAnyByteOfTheLastRecordLosesOnlyThatRecord() throws IOException {
        reopen(wal -> wal.appendPut("first", "safe"));
        int firstLength = (int) Files.size(logFile());
        reopen(wal -> wal.appendPut("second", "torn"));
        byte[] full = Files.readAllBytes(logFile());

        for (int cut = firstLength; cut < full.length; cut++) {
            Files.write(logFile(), Arrays.copyOf(full, cut));

            Store recovered = reopen(wal -> wal.appendPut("later", "kept"));
            assertEquals("safe", recovered.get("first"), "cut at " + cut);
            assertNull(recovered.get("second"), "cut at " + cut);

            // The write made after recovery must survive the next restart too
            Store restarted = reopen();
            assertEquals("kept", restarted.get("later"), "cut at " + cut);
            assertEquals(2, restarted.size(), "cut at " + cut);
        }
    }

    @Test
    void damagedRecordStopsStartupInsteadOfReturningWrongData() throws IOException {
        reopen(wal -> {
            wal.appendPut("a", "1");
            wal.appendPut("b", "2");
        });
        byte[] bytes = Files.readAllBytes(logFile());
        bytes[14] ^= 1; // one flipped bit in the first record
        Files.write(logFile(), bytes);

        IOException error = assertThrows(IOException.class, this::reopen);
        assertTrue(error.getMessage().contains("Corrupt WAL record at byte 0"), error.getMessage());
    }

    @Test
    void readsLogsWrittenBeforeChecksumsWereAdded() throws IOException {
        // a=1, b=2, delete a; with Windows line endings as the old version wrote them
        Files.writeString(logFile(), "PUT:YQ==:MQ==\r\nPUT:Yg==:Mg==\r\nDELETE:YQ==\r\n");
        reopen(wal -> wal.appendPut("c", "3"));
        Store store = reopen();
        assertNull(store.get("a"));
        assertEquals("2", store.get("b"));
        assertEquals("3", store.get("c"));
    }

    @Test
    void appendAfterCloseFailsLoudly() throws IOException {
        WAL wal = new WAL(dir, "n1");
        wal.close();
        assertThrows(IOException.class, () -> wal.appendPut("a", "1"));
    }
}
