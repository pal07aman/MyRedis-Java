import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Global server configuration and shared runtime state: config parameters,
 * the keyspace, and replication bookkeeping.
 */
public final class ServerState {

    public final Store store = new Store();

    // Config (CONFIG GET / SET)
    public volatile String dir = ".";
    public volatile String dbfilename = "dump.rdb";
    public volatile int port = 6379;

    // Replication
    public volatile boolean isReplica = false;
    public volatile String masterHost;
    public volatile int masterPort;
    public final String masterReplid = generateReplId();
    public final AtomicLong masterReplOffset = new AtomicLong(0);

    /** Connected replicas (for a master). */
    public final CopyOnWriteArrayList<ReplicaConnection> replicas = new CopyOnWriteArrayList<>();

    public String role() {
        return isReplica ? "slave" : "master";
    }

    /** A replica connection from the master's point of view. */
    public static final class ReplicaConnection {
        public final OutputStream out;
        public volatile long ackOffset = 0;

        public ReplicaConnection(OutputStream out) {
            this.out = out;
        }

        public synchronized void send(byte[] data) throws IOException {
            out.write(data);
            out.flush();
        }
    }

    /** Propagates a write command to all connected replicas. */
    public void propagate(List<String> command) {
        byte[] encoded = Resp.encodeCommand(command);
        masterReplOffset.addAndGet(encoded.length);
        for (ReplicaConnection replica : replicas) {
            try {
                replica.send(encoded);
            } catch (IOException e) {
                replicas.remove(replica);
            }
        }
    }

    private static String generateReplId() {
        // 40-char hex string, like real Redis
        String chars = "0123456789abcdef";
        StringBuilder sb = new StringBuilder(40);
        java.util.Random r = new java.util.Random();
        for (int i = 0; i < 40; i++) {
            sb.append(chars.charAt(r.nextInt(chars.length())));
        }
        return sb.toString();
    }
}
