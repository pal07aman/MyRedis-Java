import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests for {@link RdbLoader}, driven by hand-built RDB fixtures so the parser is
 * exercised without depending on a real Redis installation to produce snapshots.
 */
class RdbLoaderTest {

    @TempDir
    Path tempDir;

    /** Builds RDB byte sequences opcode by opcode. */
    private static final class RdbBuilder {
        private final ByteArrayOutputStream out = new ByteArrayOutputStream();

        RdbBuilder header() {
            out.writeBytes("REDIS0011".getBytes(StandardCharsets.US_ASCII));
            return this;
        }

        RdbBuilder aux(String key, String value) {
            out.write(0xFA);
            return string(key).string(value);
        }

        RdbBuilder selectDb(int db) {
            out.write(0xFE);
            out.write(db);
            return this;
        }

        RdbBuilder resizeDb(int size, int expires) {
            out.write(0xFB);
            out.write(size);
            out.write(expires);
            return this;
        }

        RdbBuilder stringEntry(String key, String value) {
            out.write(0x00); // value type: string
            return string(key).string(value);
        }

        RdbBuilder expiryMillis(long epochMillis) {
            out.write(0xFC);
            for (int i = 0; i < 8; i++) {
                out.write((int) ((epochMillis >> (8 * i)) & 0xFF));
            }
            return this;
        }

        RdbBuilder expirySeconds(long epochSeconds) {
            out.write(0xFD);
            for (int i = 0; i < 4; i++) {
                out.write((int) ((epochSeconds >> (8 * i)) & 0xFF));
            }
            return this;
        }

        /** An INT8-encoded integer value (special string encoding 0xC0). */
        RdbBuilder int8Entry(String key, int value) {
            out.write(0x00);
            string(key);
            out.write(0xC0);
            out.write(value);
            return this;
        }

        RdbBuilder eof() {
            out.write(0xFF);
            out.writeBytes(new byte[8]); // CRC64 placeholder; the parser stops at 0xFF
            return this;
        }

        /** Writes a length-prefixed string using the 6-bit length encoding. */
        private RdbBuilder string(String s) {
            byte[] bytes = s.getBytes(StandardCharsets.ISO_8859_1);
            if (bytes.length >= 64) {
                throw new IllegalArgumentException("fixture strings must be under 64 bytes");
            }
            out.write(bytes.length);
            out.writeBytes(bytes);
            return this;
        }

        byte[] build() {
            return out.toByteArray();
        }
    }

    /** Writes the fixture to disk and loads it into a fresh ServerState. */
    private ServerState load(byte[] rdb) throws IOException {
        Files.write(tempDir.resolve("dump.rdb"), rdb);
        ServerState state = new ServerState();
        state.dir = tempDir.toString();
        state.dbfilename = "dump.rdb";
        RdbLoader.loadInto(state);
        return state;
    }

    @Test
    void loadsStringKeys() throws IOException {
        ServerState state = load(new RdbBuilder()
                .header()
                .aux("redis-ver", "7.2.0")
                .selectDb(0)
                .resizeDb(2, 0)
                .stringEntry("foo", "bar")
                .stringEntry("baz", "qux")
                .eof()
                .build());

        assertEquals("bar", state.store.getString("foo"));
        assertEquals("qux", state.store.getString("baz"));
        assertEquals(2, state.store.keys().size());
    }

    @Test
    @DisplayName("a key whose millisecond expiry is still in the future is loaded")
    void loadsKeyWithFutureMillisecondExpiry() throws IOException {
        ServerState state = load(new RdbBuilder()
                .header()
                .selectDb(0)
                .expiryMillis(System.currentTimeMillis() + 60_000)
                .stringEntry("fresh", "value")
                .eof()
                .build());

        assertEquals("value", state.store.getString("fresh"));
    }

    @Test
    @DisplayName("a key whose expiry has already elapsed is not visible after loading")
    void dropsKeyWithElapsedExpiry() throws IOException {
        ServerState state = load(new RdbBuilder()
                .header()
                .selectDb(0)
                .expiryMillis(System.currentTimeMillis() - 60_000)
                .stringEntry("stale", "value")
                .eof()
                .build());

        assertNull(state.store.getString("stale"));
        assertFalse(state.store.exists("stale"));
    }

    @Test
    @DisplayName("second-resolution expiries (0xFD) are converted to millis")
    void loadsSecondResolutionExpiry() throws IOException {
        ServerState state = load(new RdbBuilder()
                .header()
                .selectDb(0)
                .expirySeconds(System.currentTimeMillis() / 1000 + 600)
                .stringEntry("fresh", "value")
                .expirySeconds(System.currentTimeMillis() / 1000 - 600)
                .stringEntry("stale", "value")
                .eof()
                .build());

        assertEquals("value", state.store.getString("fresh"));
        assertNull(state.store.getString("stale"));
    }

    @Test
    @DisplayName("an expiry applies only to the key it precedes")
    void expiryDoesNotLeakToTheFollowingKey() throws IOException {
        ServerState state = load(new RdbBuilder()
                .header()
                .selectDb(0)
                .expiryMillis(System.currentTimeMillis() - 60_000)
                .stringEntry("stale", "value")
                .stringEntry("permanent", "value")
                .eof()
                .build());

        assertNull(state.store.getString("stale"));
        assertEquals("value", state.store.getString("permanent"));
    }

    @Test
    @DisplayName("integer-encoded values are decoded back to their decimal text")
    void decodesInt8EncodedValues() throws IOException {
        ServerState state = load(new RdbBuilder()
                .header()
                .selectDb(0)
                .int8Entry("count", 100)
                .eof()
                .build());

        assertEquals("100", state.store.getString("count"));
    }

    @Test
    void stopsAtTheEofOpcodeAndIgnoresTrailingBytes() throws IOException {
        ByteArrayOutputStream withTrailer = new ByteArrayOutputStream();
        withTrailer.writeBytes(new RdbBuilder()
                .header()
                .selectDb(0)
                .stringEntry("foo", "bar")
                .eof()
                .build());
        withTrailer.writeBytes("garbage after EOF".getBytes(StandardCharsets.US_ASCII));

        ServerState state = load(withTrailer.toByteArray());
        assertEquals(List.of("foo"), state.store.keys());
    }

    @Test
    @DisplayName("a missing snapshot is normal on first run, not an error")
    void missingFileLeavesAnEmptyKeyspace() {
        ServerState state = new ServerState();
        state.dir = tempDir.toString();
        state.dbfilename = "does-not-exist.rdb";

        RdbLoader.loadInto(state); // must not throw
        assertTrue(state.store.keys().isEmpty());
    }

    @Test
    @DisplayName("a corrupt snapshot is reported but does not crash startup")
    void corruptFileIsToleratedAtStartup() throws IOException {
        // The loader reports the failure on stdout. Capture it rather than letting
        // it print during the build, where it looks like a real startup error.
        PrintStream original = System.out;
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        ServerState state;
        try {
            System.setOut(new PrintStream(captured, true, StandardCharsets.UTF_8));
            state = load("NOTAREDISFILE".getBytes(StandardCharsets.US_ASCII));
        } finally {
            System.setOut(original);
        }

        assertTrue(state.store.keys().isEmpty());
        assertTrue(
                captured.toString(StandardCharsets.UTF_8).contains("Failed to load RDB file"),
                "the failure should still be reported to the operator");
    }
}
