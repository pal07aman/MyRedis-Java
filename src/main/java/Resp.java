import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * RESP (REdis Serialization Protocol) parsing and serialization.
 *
 * <p>Strings are encoded/decoded using ISO-8859-1 (latin1) so that arbitrary
 * byte values round-trip losslessly (binary safety) while still letting us work
 * with Java {@link String} for convenience.
 */
public final class Resp {

    public static final java.nio.charset.Charset CHARSET = StandardCharsets.ISO_8859_1;
    public static final byte[] CRLF = {'\r', '\n'};

    private Resp() {}

    /**
     * An InputStream wrapper that counts the number of bytes consumed. Needed by
     * replicas to track the replication offset.
     */
    public static final class CountingInputStream extends InputStream {
        private final InputStream delegate;
        private long count = 0;

        public CountingInputStream(InputStream delegate) {
            this.delegate = delegate;
        }

        public long getCount() {
            return count;
        }

        @Override
        public int read() throws IOException {
            int b = delegate.read();
            if (b != -1) {
                count++;
            }
            return b;
        }
    }

    /**
     * Reads a single RESP command (an array of bulk strings) from the stream.
     *
     * @return the command as a list of argument strings, or {@code null} on EOF.
     */
    public static List<String> readCommand(InputStream in) throws IOException {
        int prefix = in.read();
        if (prefix == -1) {
            return null; // connection closed
        }

        if (prefix == '*') {
            int numArgs = (int) readInteger(in);
            List<String> args = new ArrayList<>(Math.max(numArgs, 0));
            for (int i = 0; i < numArgs; i++) {
                int type = in.read();
                if (type == -1) {
                    return null;
                }
                if (type != '$') {
                    throw new IOException("Protocol error: expected '$', got '" + (char) type + "'");
                }
                args.add(readBulkString(in));
            }
            return args;
        }

        // Inline command support (e.g. typing "PING" via telnet). Read the rest of
        // the line and split on whitespace.
        StringBuilder sb = new StringBuilder();
        sb.append((char) prefix);
        int c;
        while ((c = in.read()) != -1 && c != '\n') {
            if (c != '\r') {
                sb.append((char) c);
            }
        }
        String line = sb.toString().trim();
        if (line.isEmpty()) {
            return new ArrayList<>();
        }
        List<String> parts = new ArrayList<>();
        for (String p : line.split("\\s+")) {
            if (!p.isEmpty()) {
                parts.add(p);
            }
        }
        return parts;
    }

    /** Reads the body of a bulk string: {@code <length>\r\n<bytes>\r\n}. */
    private static String readBulkString(InputStream in) throws IOException {
        int len = (int) readInteger(in);
        if (len < 0) {
            return null; // null bulk string
        }
        byte[] buf = new byte[len];
        int read = 0;
        while (read < len) {
            int r = in.read(buf, read, len - read);
            if (r == -1) {
                throw new IOException("Unexpected EOF reading bulk string");
            }
            read += r;
        }
        // consume trailing CRLF
        in.read(); // \r
        in.read(); // \n
        return new String(buf, CHARSET);
    }

    /** Reads an integer terminated by CRLF (digits already past the type byte). */
    private static long readInteger(InputStream in) throws IOException {
        long result = 0;
        boolean negative = false;
        int c = in.read();
        if (c == '-') {
            negative = true;
            c = in.read();
        }
        while (c != -1 && c != '\r') {
            result = result * 10 + (c - '0');
            c = in.read();
        }
        in.read(); // consume '\n'
        return negative ? -result : result;
    }

    // --- Serialization helpers ---

    public static byte[] simpleString(String value) {
        return ("+" + value + "\r\n").getBytes(CHARSET);
    }

    public static byte[] error(String message) {
        return ("-" + message + "\r\n").getBytes(CHARSET);
    }

    public static byte[] integer(long value) {
        return (":" + value + "\r\n").getBytes(CHARSET);
    }

    public static byte[] bulkString(String value) {
        if (value == null) {
            return nullBulkString();
        }
        byte[] body = value.getBytes(CHARSET);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("$" + body.length + "\r\n").getBytes(CHARSET));
        out.writeBytes(body);
        out.writeBytes(CRLF);
        return out.toByteArray();
    }

    public static byte[] nullBulkString() {
        return "$-1\r\n".getBytes(CHARSET);
    }

    public static byte[] nullArray() {
        return "*-1\r\n".getBytes(CHARSET);
    }

    /** Encodes a list of strings as a RESP array of bulk strings. */
    public static byte[] array(List<String> values) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("*" + values.size() + "\r\n").getBytes(CHARSET));
        for (String v : values) {
            out.writeBytes(bulkString(v));
        }
        return out.toByteArray();
    }

    /** Encodes a command (used to propagate writes to replicas and talk to master). */
    public static byte[] encodeCommand(String... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("*" + parts.length + "\r\n").getBytes(CHARSET));
        for (String p : parts) {
            out.writeBytes(bulkString(p));
        }
        return out.toByteArray();
    }

    public static byte[] encodeCommand(List<String> parts) {
        return encodeCommand(parts.toArray(new String[0]));
    }
}
