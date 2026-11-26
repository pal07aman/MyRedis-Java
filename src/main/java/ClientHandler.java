import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Handles a single client connection: reads RESP commands, dispatches them,
 * and writes responses. Each connection runs on its own thread, so blocking
 * commands (BLPOP, XREAD BLOCK) can simply block this thread.
 */
public final class ClientHandler implements Runnable {

    private static final Set<String> WRITE_COMMANDS = Set.of(
            "SET", "DEL", "INCR", "RPUSH", "LPUSH", "LPOP", "XADD");

    private final Socket socket;
    private final ServerState state;
    private final boolean fromMaster; // true when this is the replica<-master link

    private Resp.CountingInputStream in;
    private OutputStream out;

    // Transaction state
    private boolean inMulti = false;
    private final List<List<String>> queued = new ArrayList<>();

    // Set once this connection becomes a replica (after PSYNC)
    private ServerState.ReplicaConnection replicaConn;

    public ClientHandler(Socket socket, ServerState state, boolean fromMaster) {
        this.socket = socket;
        this.state = state;
        this.fromMaster = fromMaster;
    }

    /** Used by the replica client which already has streams set up. */
    public ClientHandler(ServerState state, Resp.CountingInputStream in, OutputStream out, boolean fromMaster) {
        this.socket = null;
        this.state = state;
        this.in = in;
        this.out = out;
        this.fromMaster = fromMaster;
    }

    @Override
    public void run() {
        try (socket) {
            this.in = new Resp.CountingInputStream(socket.getInputStream());
            this.out = socket.getOutputStream();
            loop();
        } catch (IOException e) {
            // client disconnected
        } finally {
            if (replicaConn != null) {
                state.replicas.remove(replicaConn);
            }
        }
    }

    /** Reads and processes commands until the connection closes. */
    public void loop() throws IOException {
        while (true) {
            long before = in.getCount();
            List<String> args = Resp.readCommand(in);
            if (args == null) {
                break;
            }
            long consumed = in.getCount() - before;
            try {
                if (!args.isEmpty()) {
                    processCommand(args);
                }
            } catch (RuntimeException e) {
                // Malformed arguments (missing values, non-numeric counts) surface as
                // runtime exceptions from the handlers. Answer with an error instead of
                // letting the exception end this thread and drop the connection. A
                // replica applying the master's stream stays silent, as it does for
                // every other reply.
                if (!fromMaster) {
                    write(Resp.error(errorMessage(args.get(0), e)));
                }
            }
            // A replica tracks how many bytes of the master's stream it has processed
            // so it can report its offset in REPLCONF ACK. Like real Redis, a command's
            // bytes count only once it has been processed: the reply to a GETACK
            // reports the offset *before* that GETACK (0 for the first one).
            if (fromMaster) {
                state.masterReplOffset.addAndGet(consumed);
            }
        }
    }

    /**
     * Maps a runtime exception thrown while handling {@code command} to a Redis-style
     * error message (without the leading {@code -}).
     */
    static String errorMessage(String command, RuntimeException e) {
        if (e instanceof NumberFormatException) {
            return "ERR value is not an integer or out of range";
        }
        if (e instanceof IndexOutOfBoundsException) {
            return "ERR wrong number of arguments for '" + command.toLowerCase() + "' command";
        }
        return "ERR " + (e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
    }

    /** Runs a command, converting a malformed-argument exception into an error reply. */
    private byte[] executeSafely(List<String> args) throws IOException {
        try {
            return execute(args);
        } catch (RuntimeException e) {
            return Resp.error(errorMessage(args.get(0), e));
        }
    }

    /** True if {@code response} is a RESP error, i.e. the command did not take effect. */
    private static boolean isError(byte[] response) {
        return response != null && response.length > 0 && response[0] == '-';
    }

    private void processCommand(List<String> args) throws IOException {
        String command = args.get(0).toUpperCase();

        // Transaction queuing: while in MULTI, queue everything except control commands.
        if (inMulti && !command.equals("EXEC") && !command.equals("DISCARD") && !command.equals("MULTI")) {
            queued.add(args);
            write(Resp.simpleString("QUEUED"));
            return;
        }

        switch (command) {
            case "MULTI" -> {
                inMulti = true;
                write(Resp.simpleString("OK"));
            }
            case "DISCARD" -> {
                if (!inMulti) {
                    write(Resp.error("ERR DISCARD without MULTI"));
                } else {
                    inMulti = false;
                    queued.clear();
                    write(Resp.simpleString("OK"));
                }
            }
            case "EXEC" -> execTransaction();
            case "PSYNC" -> handlePsync();
            case "WAIT" -> handleWait(args);
            case "REPLCONF" -> handleReplconf(args);
            case "SUBSCRIBE", "BLPOP" -> handleBlocking(command, args);
            default -> {
                byte[] response = executeSafely(args);
                // Propagate successful writes to replicas (master only, not when applying
                // from master). A rejected write changed nothing, so replicas skip it too.
                if (!fromMaster && !state.isReplica && WRITE_COMMANDS.contains(command)
                        && !isError(response)) {
                    state.propagate(args);
                }
                // A replica applying commands from the master stays silent, except for
                // REPLCONF GETACK (handled in handleReplconf).
                if (response != null && !(fromMaster && !command.equals("REPLCONF"))) {
                    write(response);
                }
            }
        }
    }

    /**
     * Executes a single command and returns its RESP-encoded response, or null if
     * the response was written directly / there is none.
     */
    private byte[] execute(List<String> args) throws IOException {
        String command = args.get(0).toUpperCase();
        return switch (command) {
            case "PING" -> args.size() > 1 ? Resp.bulkString(args.get(1)) : Resp.simpleString("PONG");
            case "ECHO" -> Resp.bulkString(arg(args, 1));
            case "SET" -> doSet(args);
            case "GET" -> doGet(args);
            case "DEL" -> doDel(args);
            case "EXISTS" -> doExists(args);
            case "INCR" -> doIncr(args);
            case "TYPE" -> Resp.simpleString(state.store.typeOf(arg(args, 1)).label);
            case "KEYS" -> doKeys(args);
            case "CONFIG" -> doConfig(args);
            case "INFO" -> doInfo(args);
            case "RPUSH" -> doPush(args, false);
            case "LPUSH" -> doPush(args, true);
            case "LRANGE" -> doLrange(args);
            case "LLEN" -> doLlen(args);
            case "LPOP" -> doLpop(args);
            case "XADD" -> doXadd(args);
            case "XRANGE" -> doXrange(args);
            case "XREAD" -> doXread(args);
            default -> Resp.error("ERR unknown command '" + args.get(0) + "'");
        };
    }

    // --- String / generic commands ---

    private byte[] doSet(List<String> args) {
        if (args.size() < 3) {
            return Resp.error("ERR wrong number of arguments for 'set' command");
        }
        String key = args.get(1);
        String value = args.get(2);
        long expiryAt = Long.MAX_VALUE;
        for (int i = 3; i < args.size(); i++) {
            String flag = args.get(i).toUpperCase();
            switch (flag) {
                case "EX" -> expiryAt = System.currentTimeMillis() + Long.parseLong(args.get(++i)) * 1000;
                case "PX" -> expiryAt = System.currentTimeMillis() + Long.parseLong(args.get(++i));
                case "EXAT" -> expiryAt = Long.parseLong(args.get(++i)) * 1000;
                case "PXAT" -> expiryAt = Long.parseLong(args.get(++i));
                default -> { /* ignore */ }
            }
        }
        state.store.setString(key, value, expiryAt);
        return Resp.simpleString("OK");
    }

    private byte[] doGet(List<String> args) {
        String value = state.store.getString(arg(args, 1));
        return value == null ? Resp.nullBulkString() : Resp.bulkString(value);
    }

    private byte[] doDel(List<String> args) {
        int deleted = 0;
        for (int i = 1; i < args.size(); i++) {
            if (state.store.delete(args.get(i))) {
                deleted++;
            }
        }
        return Resp.integer(deleted);
    }

    private byte[] doExists(List<String> args) {
        int count = 0;
        for (int i = 1; i < args.size(); i++) {
            if (state.store.exists(args.get(i))) {
                count++;
            }
        }
        return Resp.integer(count);
    }

    private byte[] doIncr(List<String> args) {
        try {
            long updated = state.store.incrBy(arg(args, 1), 1);
            return Resp.integer(updated);
        } catch (NumberFormatException e) {
            return Resp.error("ERR value is not an integer or out of range");
        } catch (IllegalStateException e) {
            return Resp.error("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
    }

    private byte[] doKeys(List<String> args) {
        // Only the "*" pattern is required by the challenge.
        List<String> keys = state.store.keys();
        return Resp.array(keys);
    }

    private byte[] doConfig(List<String> args) {
        if (args.size() >= 3 && args.get(1).equalsIgnoreCase("GET")) {
            String param = args.get(2).toLowerCase();
            String value = switch (param) {
                case "dir" -> state.dir;
                case "dbfilename" -> state.dbfilename;
                default -> null;
            };
            if (value == null) {
                return Resp.array(new ArrayList<>());
            }
            return Resp.array(List.of(param, value));
        }
        return Resp.error("ERR unsupported CONFIG subcommand");
    }

    private byte[] doInfo(List<String> args) {
        StringBuilder sb = new StringBuilder();
        sb.append("# Replication\r\n");
        sb.append("role:").append(state.role()).append("\r\n");
        sb.append("connected_slaves:").append(state.replicas.size()).append("\r\n");
        sb.append("master_replid:").append(state.masterReplid).append("\r\n");
        sb.append("master_repl_offset:").append(state.masterReplOffset.get()).append("\r\n");
        return Resp.bulkString(sb.toString());
    }

    // --- List commands ---

    private byte[] doPush(List<String> args, boolean left) {
        if (args.size() < 3) {
            return Resp.error("ERR wrong number of arguments");
        }
        String key = args.get(1);
        List<String> values = args.subList(2, args.size());
        try {
            int size = left ? state.store.lpush(key, new ArrayList<>(values))
                            : state.store.rpush(key, new ArrayList<>(values));
            return Resp.integer(size);
        } catch (IllegalStateException e) {
            return Resp.error("WRONGTYPE Operation against a key holding the wrong kind of value");
        }
    }

    private byte[] doLrange(List<String> args) {
        if (args.size() < 4) {
            return Resp.error("ERR wrong number of arguments for 'lrange' command");
        }
        int start = Integer.parseInt(args.get(2));
        int stop = Integer.parseInt(args.get(3));
        return Resp.array(state.store.lrange(args.get(1), start, stop));
    }

    private byte[] doLlen(List<String> args) {
        return Resp.integer(state.store.llen(arg(args, 1)));
    }

    private byte[] doLpop(List<String> args) {
        String key = args.get(1);
        int count = args.size() > 2 ? Integer.parseInt(args.get(2)) : 1;
        List<String> popped = state.store.lpop(key, count);
        if (args.size() > 2) {
            return Resp.array(popped);
        }
        return popped.isEmpty() ? Resp.nullBulkString() : Resp.bulkString(popped.get(0));
    }

    // --- Stream commands ---

    private byte[] doXadd(List<String> args) {
        String key = args.get(1);
        String idArg = args.get(2);
        List<String> fields = new ArrayList<>(args.subList(3, args.size()));

        Store.StreamEntry last = state.store.lastStreamEntry(key);
        long lastMs = last == null ? 0 : last.ms;
        long lastSeq = last == null ? 0 : last.seq;

        long ms, seq;
        if (idArg.equals("*")) {
            ms = System.currentTimeMillis();
            seq = (ms == lastMs) ? lastSeq + 1 : 0;
        } else {
            String[] parts = idArg.split("-");
            ms = Long.parseLong(parts[0]);
            if (parts.length == 1 || parts[1].equals("*")) {
                if (ms == lastMs) {
                    seq = lastSeq + 1;
                } else {
                    seq = (ms == 0) ? 1 : 0;
                }
            } else {
                seq = Long.parseLong(parts[1]);
            }
        }

        if (ms == 0 && seq == 0) {
            return Resp.error("ERR The ID specified in XADD must be greater than 0-0");
        }
        if (last != null && (ms < lastMs || (ms == lastMs && seq <= lastSeq))) {
            return Resp.error("ERR The ID specified in XADD is equal or smaller than the target stream top item");
        }

        Store.StreamEntry entry = state.store.xadd(key, ms, seq, fields);
        return Resp.bulkString(entry.id);
    }

    private byte[] doXrange(List<String> args) {
        String key = args.get(1);
        String startArg = args.get(2);
        String endArg = args.get(3);

        long[] start = parseRangeId(startArg, true);
        long[] end = parseRangeId(endArg, false);

        List<Store.StreamEntry> entries = state.store.streamEntries(key);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int matched = 0;
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        for (Store.StreamEntry e : entries) {
            if (compareId(e.ms, e.seq, start[0], start[1]) >= 0
                    && compareId(e.ms, e.seq, end[0], end[1]) <= 0) {
                body.writeBytes(encodeStreamEntry(e));
                matched++;
            }
        }
        out.writeBytes(("*" + matched + "\r\n").getBytes(Resp.CHARSET));
        out.writeBytes(body.toByteArray());
        return out.toByteArray();
    }

    private byte[] doXread(List<String> args) throws IOException {
        // XREAD [BLOCK ms] STREAMS key [key ...] id [id ...]
        int idx = 1;
        long blockMs = -1;
        if (args.get(idx).equalsIgnoreCase("BLOCK")) {
            blockMs = Long.parseLong(args.get(idx + 1));
            idx += 2;
        }
        // skip "STREAMS"
        idx++;
        int remaining = args.size() - idx;
        int numStreams = remaining / 2;
        List<String> keys = new ArrayList<>();
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < numStreams; i++) {
            keys.add(args.get(idx + i));
            ids.add(args.get(idx + numStreams + i));
        }

        // Resolve "$" to the current last id of each stream.
        long[][] afterIds = new long[numStreams][2];
        for (int i = 0; i < numStreams; i++) {
            if (ids.get(i).equals("$")) {
                Store.StreamEntry last = state.store.lastStreamEntry(keys.get(i));
                afterIds[i] = last == null ? new long[]{0, 0} : new long[]{last.ms, last.seq};
            } else {
                afterIds[i] = parseRangeId(ids.get(i), true);
                // XREAD is exclusive, so we want entries strictly greater than the id.
            }
        }

        long deadline = blockMs == 0 ? Long.MAX_VALUE : System.currentTimeMillis() + blockMs;
        while (true) {
            byte[] result = buildXreadResult(keys, afterIds);
            if (result != null) {
                return result;
            }
            if (blockMs < 0) {
                return Resp.nullArray(); // non-blocking, nothing yet
            }
            if (System.currentTimeMillis() >= deadline) {
                return Resp.nullArray();
            }
            sleep(50);
        }
    }

    private byte[] buildXreadResult(List<String> keys, long[][] afterIds) {
        ByteArrayOutputStream streamsBody = new ByteArrayOutputStream();
        int streamsWithData = 0;
        for (int i = 0; i < keys.size(); i++) {
            List<Store.StreamEntry> entries = state.store.streamEntries(keys.get(i));
            ByteArrayOutputStream entriesBody = new ByteArrayOutputStream();
            int count = 0;
            for (Store.StreamEntry e : entries) {
                if (compareId(e.ms, e.seq, afterIds[i][0], afterIds[i][1]) > 0) {
                    entriesBody.writeBytes(encodeStreamEntry(e));
                    count++;
                }
            }
            if (count > 0) {
                streamsWithData++;
                streamsBody.writeBytes(("*2\r\n").getBytes(Resp.CHARSET));
                streamsBody.writeBytes(Resp.bulkString(keys.get(i)));
                streamsBody.writeBytes(("*" + count + "\r\n").getBytes(Resp.CHARSET));
                streamsBody.writeBytes(entriesBody.toByteArray());
            }
        }
        if (streamsWithData == 0) {
            return null;
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("*" + streamsWithData + "\r\n").getBytes(Resp.CHARSET));
        out.writeBytes(streamsBody.toByteArray());
        return out.toByteArray();
    }

    /** Encodes one stream entry as [id, [f1, v1, ...]]. */
    private byte[] encodeStreamEntry(Store.StreamEntry e) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes("*2\r\n".getBytes(Resp.CHARSET));
        out.writeBytes(Resp.bulkString(e.id));
        out.writeBytes(("*" + e.fields.size() + "\r\n").getBytes(Resp.CHARSET));
        for (String f : e.fields) {
            out.writeBytes(Resp.bulkString(f));
        }
        return out.toByteArray();
    }

    private long[] parseRangeId(String id, boolean isStart) {
        if (id.equals("-")) {
            return new long[]{0, 0};
        }
        if (id.equals("+")) {
            return new long[]{Long.MAX_VALUE, Long.MAX_VALUE};
        }
        String[] parts = id.split("-");
        long ms = Long.parseLong(parts[0]);
        long seq;
        if (parts.length > 1) {
            seq = Long.parseLong(parts[1]);
        } else {
            seq = isStart ? 0 : Long.MAX_VALUE;
        }
        return new long[]{ms, seq};
    }

    private int compareId(long ms1, long seq1, long ms2, long seq2) {
        if (ms1 != ms2) {
            return Long.compare(ms1, ms2);
        }
        return Long.compare(seq1, seq2);
    }

    // --- Transactions ---

    private void execTransaction() throws IOException {
        if (!inMulti) {
            write(Resp.error("ERR EXEC without MULTI"));
            return;
        }
        inMulti = false;
        List<List<String>> commands = new ArrayList<>(queued);
        queued.clear();

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("*" + commands.size() + "\r\n").getBytes(Resp.CHARSET));
        for (List<String> cmd : commands) {
            // Like Redis, one failing command inside EXEC yields an error entry in the
            // reply array; the rest of the transaction still runs.
            byte[] resp = executeSafely(cmd);
            if (!state.isReplica && WRITE_COMMANDS.contains(cmd.get(0).toUpperCase())
                    && !isError(resp)) {
                state.propagate(cmd);
            }
            out.writeBytes(resp == null ? Resp.nullBulkString() : resp);
        }
        write(out.toByteArray());
    }

    // --- Blocking commands (BLPOP) ---

    private void handleBlocking(String command, List<String> args) throws IOException {
        if (command.equals("BLPOP")) {
            String key = args.get(1);
            double timeout = Double.parseDouble(args.get(args.size() - 1));
            long deadline = timeout == 0 ? Long.MAX_VALUE
                    : System.currentTimeMillis() + (long) (timeout * 1000);
            while (true) {
                List<String> popped = state.store.lpop(key, 1);
                if (!popped.isEmpty()) {
                    write(Resp.array(List.of(key, popped.get(0))));
                    return;
                }
                if (System.currentTimeMillis() >= deadline) {
                    write(Resp.nullArray());
                    return;
                }
                sleep(50);
            }
        } else {
            write(Resp.error("ERR unsupported command"));
        }
    }

    // --- Replication ---

    private void handleReplconf(List<String> args) throws IOException {
        String sub = args.get(1).toUpperCase();
        if (sub.equals("GETACK")) {
            // Replica replies with its current processed offset.
            long offset = state.masterReplOffset.get();
            write(Resp.encodeCommand("REPLCONF", "ACK", Long.toString(offset)));
        } else if (sub.equals("ACK")) {
            // Master receives an ACK from a replica; update its offset, no reply.
            long offset = Long.parseLong(args.get(2));
            if (replicaConn != null) {
                replicaConn.ackOffset = offset;
            }
        } else {
            // listening-port / capa
            write(Resp.simpleString("OK"));
        }
    }

    private void handlePsync() throws IOException {
        write(Resp.simpleString("FULLRESYNC " + state.masterReplid + " " + state.masterReplOffset.get()));
        byte[] rdb = emptyRdb();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("$" + rdb.length + "\r\n").getBytes(Resp.CHARSET));
        out.writeBytes(rdb); // no trailing CRLF after RDB payload
        write(out.toByteArray());

        // Register this connection as a replica.
        replicaConn = new ServerState.ReplicaConnection(out());
        state.replicas.add(replicaConn);
    }

    private void handleWait(List<String> args) throws IOException {
        int numReplicas = Integer.parseInt(args.get(1));
        long timeoutMs = Long.parseLong(args.get(2));

        long targetOffset = state.masterReplOffset.get();
        if (targetOffset == 0) {
            write(Resp.integer(state.replicas.size()));
            return;
        }

        // Ask all replicas for their current offset.
        byte[] getack = Resp.encodeCommand("REPLCONF", "GETACK", "*");
        state.masterReplOffset.addAndGet(getack.length);
        for (ServerState.ReplicaConnection r : state.replicas) {
            try {
                r.send(getack);
            } catch (IOException ignored) {
            }
        }

        long deadline = System.currentTimeMillis() + timeoutMs;
        int acked;
        while (true) {
            acked = 0;
            for (ServerState.ReplicaConnection r : state.replicas) {
                if (r.ackOffset >= targetOffset) {
                    acked++;
                }
            }
            if (acked >= numReplicas || System.currentTimeMillis() >= deadline) {
                break;
            }
            sleep(20);
        }
        write(Resp.integer(acked));
    }

    /** The minimal valid empty RDB payload, as a byte array. */
    private static byte[] emptyRdb() {
        String hex = "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fff06e3bfec0ff5aa2";
        byte[] data = new byte[hex.length() / 2];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return data;
    }

    // --- Helpers ---

    private OutputStream out() {
        return out;
    }

    private void write(byte[] data) throws IOException {
        out.write(data);
        out.flush();
    }

    private static String arg(List<String> args, int i) {
        return i < args.size() ? args.get(i) : "";
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
