import java.io.DataInputStream;
import java.io.EOFException;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Minimal RDB file reader. Supports the subset of the format exercised by the
 * CodeCrafters persistence stages: header, auxiliary fields, the database
 * selector, resize hints, string values, and key expiry (seconds and millis).
 */
public final class RdbLoader {

    private RdbLoader() {}

    public static void loadInto(ServerState state) {
        Path path = Paths.get(state.dir, state.dbfilename);
        if (!Files.exists(path)) {
            // No RDB file yet; nothing to load. This is normal on first run.
            return;
        }
        try (DataInputStream in = new DataInputStream(new FileInputStream(path.toFile()))) {
            parse(in, state.store);
        } catch (IOException e) {
            System.out.println("Failed to load RDB file: " + e.getMessage());
        }
    }

    private static void parse(DataInputStream in, Store store) throws IOException {
        byte[] magic = new byte[5];
        in.readFully(magic);
        if (!"REDIS".equals(new String(magic, StandardCharsets.US_ASCII))) {
            throw new IOException("Invalid RDB magic");
        }
        byte[] version = new byte[4];
        in.readFully(version); // e.g. "0011"

        long expiryAt = Long.MAX_VALUE;

        while (true) {
            int opcode = in.read();
            if (opcode == -1) {
                break;
            }
            switch (opcode) {
                case 0xFF -> { // EOF
                    return;
                }
                case 0xFE -> { // SELECTDB
                    readLength(in);
                    expiryAt = Long.MAX_VALUE;
                }
                case 0xFB -> { // RESIZEDB
                    readLength(in); // hash table size
                    readLength(in); // expires table size
                }
                case 0xFA -> { // AUX field
                    readString(in); // key
                    readString(in); // value
                }
                case 0xFD -> { // expiry in seconds (4 bytes, little-endian)
                    long seconds = readUInt32LE(in);
                    expiryAt = seconds * 1000L;
                }
                case 0xFC -> { // expiry in millis (8 bytes, little-endian)
                    expiryAt = readUInt64LE(in);
                }
                default -> {
                    // opcode is the value type byte. 0x00 = string.
                    String key = readString(in);
                    String value = readString(in); // only string values supported
                    if (opcode == 0x00) {
                        store.loadString(key, value, expiryAt);
                    }
                    expiryAt = Long.MAX_VALUE;
                }
            }
        }
    }

    /**
     * Reads a length-encoded value. Returns a long length, or a negative sentinel
     * encoding a special format that {@link #readString} handles.
     */
    private static long readLength(DataInputStream in) throws IOException {
        int first = in.read();
        if (first == -1) {
            throw new EOFException();
        }
        int type = (first & 0xC0) >> 6;
        switch (type) {
            case 0 -> {
                return first & 0x3F; // 6-bit length
            }
            case 1 -> {
                int next = in.read();
                return ((first & 0x3F) << 8) | next; // 14-bit length
            }
            case 2 -> {
                if ((first & 0x3F) == 0) {
                    return readUInt32BE(in); // 32-bit length
                } else {
                    return readUInt64BE(in); // 64-bit length (0x81)
                }
            }
            default -> {
                // Special encoding: signal via negative number carrying the format id.
                return -(first & 0x3F) - 1;
            }
        }
    }

    private static String readString(DataInputStream in) throws IOException {
        long len = readLength(in);
        if (len >= 0) {
            byte[] buf = new byte[(int) len];
            in.readFully(buf);
            return new String(buf, StandardCharsets.ISO_8859_1);
        }
        // Special encoding
        int format = (int) (-len - 1);
        switch (format) {
            case 0 -> { // INT8
                return Integer.toString((byte) in.read());
            }
            case 1 -> { // INT16 little-endian
                int lo = in.read();
                int hi = in.read();
                return Integer.toString((short) ((hi << 8) | lo));
            }
            case 2 -> { // INT32 little-endian
                return Long.toString(readUInt32LE(in));
            }
            default -> throw new IOException("Unsupported string encoding: " + format);
        }
    }

    private static long readUInt32LE(DataInputStream in) throws IOException {
        long b0 = in.read();
        long b1 = in.read();
        long b2 = in.read();
        long b3 = in.read();
        return (b0) | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    private static long readUInt64LE(DataInputStream in) throws IOException {
        long result = 0;
        for (int i = 0; i < 8; i++) {
            result |= ((long) in.read()) << (8 * i);
        }
        return result;
    }

    private static long readUInt32BE(DataInputStream in) throws IOException {
        long b0 = in.read();
        long b1 = in.read();
        long b2 = in.read();
        long b3 = in.read();
        return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
    }

    private static long readUInt64BE(DataInputStream in) throws IOException {
        long result = 0;
        for (int i = 0; i < 8; i++) {
            result = (result << 8) | in.read();
        }
        return result;
    }
}
