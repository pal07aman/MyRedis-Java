import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Tests for command dispatch in {@link ClientHandler}. Each test feeds a byte stream
 * of RESP commands through {@link ClientHandler#loop()} and inspects the bytes it
 * wrote back, so no sockets are involved.
 */
class ClientHandlerTest {

    private ServerState state;

    @BeforeEach
    void setUp() {
        state = new ServerState();
    }

    /** Encodes each command as a RESP array; commands are separated by '|' tokens. */
    private static byte[] commands(String... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int start = 0;
        for (int i = 0; i <= parts.length; i++) {
            if (i == parts.length || parts[i].equals("|")) {
                String[] cmd = java.util.Arrays.copyOfRange(parts, start, i);
                out.writeBytes(Resp.encodeCommand(cmd));
                start = i + 1;
            }
        }
        return out.toByteArray();
    }

    /** Runs the commands through a handler and returns everything it replied. */
    private String run(boolean fromMaster, String... parts) throws IOException {
        Resp.CountingInputStream in =
                new Resp.CountingInputStream(new ByteArrayInputStream(commands(parts)));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        new ClientHandler(state, in, out, fromMaster).loop();
        return out.toString(Resp.CHARSET);
    }

    private String run(String... parts) throws IOException {
        return run(false, parts);
    }

    @Nested
    @DisplayName("malformed arguments")
    class MalformedArguments {

        @Test
        @DisplayName("missing argument replies with a wrong-number-of-arguments error")
        void missingArgument() throws IOException {
            assertEquals("-ERR wrong number of arguments for 'lpop' command\r\n", run("LPOP"));
        }

        @Test
        @DisplayName("non-numeric index replies with a not-an-integer error")
        void nonNumericIndex() throws IOException {
            assertEquals("-ERR value is not an integer or out of range\r\n",
                    run("LRANGE", "k", "a", "b"));
        }

        @Test
        @DisplayName("a rejected SET does not store the key")
        void rejectedSetStoresNothing() throws IOException {
            assertEquals("-ERR value is not an integer or out of range\r\n",
                    run("SET", "k", "v", "EX", "abc"));
            assertNull(state.store.getString("k"));
        }

        @Test
        @DisplayName("commands handled outside execute() are covered too")
        void commandsOutsideExecute() throws IOException {
            assertEquals("-ERR value is not an integer or out of range\r\n",
                    run("WAIT", "one", "100"));
            assertEquals("-ERR wrong number of arguments for 'blpop' command\r\n",
                    run("BLPOP"));
        }

        @Test
        @DisplayName("the connection keeps serving commands after an error")
        void connectionSurvives() throws IOException {
            assertEquals("-ERR wrong number of arguments for 'xadd' command\r\n+PONG\r\n",
                    run("XADD", "|", "PING"));
        }

        @Test
        @DisplayName("a replica applying the master's stream stays silent on errors")
        void replicaStaysSilent() throws IOException {
            assertEquals("", run(true, "LPOP", "|", "SET", "k", "v"));
            assertEquals("v", state.store.getString("k"));
        }
    }

    @Nested
    @DisplayName("transactions")
    class Transactions {

        @Test
        @DisplayName("a failing queued command becomes an error entry; the rest still run")
        void failingCommandInsideExec() throws IOException {
            String reply = run("MULTI", "|", "SET", "a", "1", "|", "LRANGE", "a", "x", "y",
                    "|", "INCR", "a", "|", "EXEC");
            assertEquals("+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n"
                    + "*3\r\n+OK\r\n-ERR value is not an integer or out of range\r\n:2\r\n",
                    reply);
        }
    }

    @Nested
    @DisplayName("propagation to replicas")
    class Propagation {

        private ByteArrayOutputStream replicaOut;

        @BeforeEach
        void addReplica() {
            replicaOut = new ByteArrayOutputStream();
            state.replicas.add(new ServerState.ReplicaConnection(replicaOut));
        }

        @Test
        void successfulWriteIsPropagated() throws IOException {
            run("SET", "k", "v");
            byte[] expected = Resp.encodeCommand("SET", "k", "v");
            assertEquals(new String(expected, Resp.CHARSET), replicaOut.toString(Resp.CHARSET));
            assertEquals(expected.length, state.masterReplOffset.get());
        }

        @Test
        @DisplayName("a rejected write is not propagated and does not move the offset")
        void rejectedWriteIsNotPropagated() throws IOException {
            run("SET", "k", "v", "EX", "abc", "|", "SET", "only-key");
            assertEquals("", replicaOut.toString(Resp.CHARSET));
            assertEquals(0, state.masterReplOffset.get());
        }

        @Test
        @DisplayName("inside EXEC, only the commands that succeeded are propagated")
        void execPropagatesOnlySuccesses() throws IOException {
            run("MULTI", "|", "LPOP", "|", "SET", "k", "v", "|", "EXEC");
            assertEquals(new String(Resp.encodeCommand("SET", "k", "v"), Resp.CHARSET),
                    replicaOut.toString(Resp.CHARSET));
        }
    }

    @Nested
    @DisplayName("replica offset tracking")
    class ReplicaOffset {

        private String ack(long offset) {
            return new String(Resp.encodeCommand("REPLCONF", "ACK", Long.toString(offset)),
                    Resp.CHARSET);
        }

        @Test
        @DisplayName("GETACK reports bytes processed before it, then counts itself")
        void getackExcludesItself() throws IOException {
            int getack = Resp.encodeCommand("REPLCONF", "GETACK", "*").length; // 37
            int set = Resp.encodeCommand("SET", "foo", "1").length;            // 29
            String reply = run(true, "REPLCONF", "GETACK", "*", "|", "SET", "foo", "1",
                    "|", "REPLCONF", "GETACK", "*");
            assertEquals(ack(0) + ack(getack + set), reply);
            assertEquals(2L * getack + set, state.masterReplOffset.get());
        }

        @Test
        @DisplayName("a command that fails on the replica still advances the offset")
        void failedCommandStillCounts() throws IOException {
            run(true, "LPOP");
            assertEquals(Resp.encodeCommand("LPOP").length, state.masterReplOffset.get());
        }
    }

    @Nested
    @DisplayName("errorMessage")
    class ErrorMessage {

        @Test
        void numberFormat() {
            assertEquals("ERR value is not an integer or out of range",
                    ClientHandler.errorMessage("INCR", new NumberFormatException("x")));
        }

        @Test
        void indexOutOfBoundsUsesLowercaseCommandName() {
            assertEquals("ERR wrong number of arguments for 'get' command",
                    ClientHandler.errorMessage("GET", new IndexOutOfBoundsException()));
        }

        @Test
        void otherExceptionUsesItsMessage() {
            assertEquals("ERR boom",
                    ClientHandler.errorMessage("PING", new IllegalArgumentException("boom")));
        }

        @Test
        void otherExceptionWithoutMessageUsesClassName() {
            assertEquals("ERR NullPointerException",
                    ClientHandler.errorMessage("PING", new NullPointerException()));
        }
    }
}
