import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;

/**
 * Runs on a replica: connects to the master, performs the replication handshake,
 * receives the RDB snapshot, then continuously applies commands propagated by
 * the master.
 */
public final class ReplicaClient implements Runnable {

    private final ServerState state;

    public ReplicaClient(ServerState state) {
        this.state = state;
    }

    @Override
    public void run() {
        try {
            Socket socket = new Socket(state.masterHost, state.masterPort);
            Resp.CountingInputStream in = new Resp.CountingInputStream(socket.getInputStream());
            OutputStream out = socket.getOutputStream();

            handshake(in, out);
            readRdb(in);

            // Hand off to a ClientHandler that applies commands from the master.
            ClientHandler handler = new ClientHandler(state, in, out, true);
            handler.loop();
        } catch (IOException e) {
            System.out.println("Replica connection to master failed: " + e.getMessage());
        }
    }

    private void handshake(InputStream in, OutputStream out) throws IOException {
        // 1) PING
        send(out, Resp.encodeCommand("PING"));
        readLine(in);

        // 2) REPLCONF listening-port <port>
        send(out, Resp.encodeCommand("REPLCONF", "listening-port", Integer.toString(state.port)));
        readLine(in);

        // 3) REPLCONF capa psync2
        send(out, Resp.encodeCommand("REPLCONF", "capa", "psync2"));
        readLine(in);

        // 4) PSYNC ? -1  ->  +FULLRESYNC <replid> <offset>
        send(out, Resp.encodeCommand("PSYNC", "?", "-1"));
        readLine(in);
    }

    /** Reads the RDB bulk payload: {@code $<length>\r\n<bytes>} (no trailing CRLF). */
    private void readRdb(InputStream in) throws IOException {
        int b = in.read();
        while (b != -1 && b != '$') {
            b = in.read();
        }
        if (b == -1) {
            throw new IOException("EOF while waiting for RDB payload");
        }
        // read length
        StringBuilder len = new StringBuilder();
        int c;
        while ((c = in.read()) != -1 && c != '\r') {
            len.append((char) c);
        }
        in.read(); // '\n'
        int length = Integer.parseInt(len.toString().trim());
        byte[] buf = new byte[length];
        int read = 0;
        while (read < length) {
            int r = in.read(buf, read, length - read);
            if (r == -1) {
                throw new IOException("EOF while reading RDB payload");
            }
            read += r;
        }
        // We don't load the empty RDB; real datasets would be parsed here.
    }

    private void send(OutputStream out, byte[] data) throws IOException {
        out.write(data);
        out.flush();
    }

    private String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        int c;
        while ((c = in.read()) != -1 && c != '\n') {
            if (c != '\r') {
                sb.append((char) c);
            }
        }
        return sb.toString();
    }
}
