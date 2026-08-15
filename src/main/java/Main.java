import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Entry point for the Redis clone. Parses command-line arguments, loads any RDB
 * snapshot, optionally connects to a master (replica mode), and accepts client
 * connections.
 *
 * Supported flags:
 *   --port &lt;n&gt;
 *   --dir &lt;path&gt;
 *   --dbfilename &lt;name&gt;
 *   --replicaof "&lt;host&gt; &lt;port&gt;"   (or: --replicaof &lt;host&gt; &lt;port&gt;)
 */
public final class Main {

    private static final String USAGE = """
            Usage: redis-server [options]
              --port <n>                  port to listen on (default 6379)
              --dir <path>                directory holding the RDB file (default .)
              --dbfilename <name>         RDB file name (default dump.rdb)
              --replicaof "<host> <port>" replicate the given master""";

    public static void main(String[] args) {
        ServerState state = new ServerState();
        parseArgs(args, state);

        // Load persisted data, if any.
        RdbLoader.loadInto(state);

        // If we're a replica, connect to the master in the background.
        if (state.isReplica) {
            Thread replicaThread = new Thread(new ReplicaClient(state), "replica-client");
            replicaThread.setDaemon(true);
            replicaThread.start();
        }

        System.out.println("Redis server starting on port " + state.port + " (role=" + state.role() + ")");

        ExecutorService threadPool = Executors.newCachedThreadPool();

        // SO_REUSEADDR only takes effect if set before bind, so bind explicitly.
        try (ServerSocket serverSocket = new ServerSocket()) {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(state.port));
            installShutdownHook(serverSocket, threadPool);

            while (!serverSocket.isClosed()) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    threadPool.submit(new ClientHandler(clientSocket, state, false));
                } catch (IOException e) {
                    if (serverSocket.isClosed()) {
                        break; // the shutdown hook closed the socket
                    }
                    // One failed connection (client hung up mid-handshake, transient
                    // reset) must not take the whole accept loop down.
                    System.out.println("Failed to accept connection: " + e.getMessage());
                }
            }
        } catch (IOException e) {
            // Only bind/close failures reach here now.
            System.err.println("Fatal server error: " + e.getMessage());
            System.exit(1);
        } finally {
            threadPool.shutdown();
        }
    }

    /** Closes the listening socket and stops serving clients on SIGTERM / Ctrl-C. */
    private static void installShutdownHook(ServerSocket serverSocket, ExecutorService threadPool) {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down");
            try {
                serverSocket.close();
            } catch (IOException e) {
                // Nothing useful to do this late in the lifecycle.
            }
            threadPool.shutdownNow();
        }, "shutdown-hook"));
    }

    private static void parseArgs(String[] args, ServerState state) {
        for (int i = 0; i < args.length; i++) {
            String flag = args[i].toLowerCase(Locale.ROOT);
            switch (flag) {
                case "--port" -> state.port = parsePort(requireValue(args, ++i, flag), flag);
                case "--dir" -> state.dir = requireValue(args, ++i, flag);
                case "--dbfilename" -> state.dbfilename = requireValue(args, ++i, flag);
                case "--replicaof" -> {
                    String value = requireValue(args, ++i, flag);
                    // CodeCrafters passes "<host> <port>" as one argument; real
                    // redis-server takes two. Accept either spelling.
                    String[] parts = value.split("\\s+");
                    String host = parts[0];
                    String portText = parts.length >= 2 ? parts[1] : requireValue(args, ++i, flag);
                    state.isReplica = true;
                    state.masterHost = host;
                    state.masterPort = parsePort(portText, flag);
                }
                case "--help", "-h" -> {
                    System.out.println(USAGE);
                    System.exit(0);
                }
                default -> { /* ignore unknown flags */ }
            }
        }
    }

    private static String requireValue(String[] args, int index, String flag) {
        if (index >= args.length) {
            fail("Missing value for " + flag);
        }
        return args[index];
    }

    private static int parsePort(String text, String flag) {
        int port;
        try {
            port = Integer.parseInt(text.trim());
        } catch (NumberFormatException e) {
            fail("Invalid port for " + flag + ": " + text);
            return -1; // unreachable; fail() exits
        }
        if (port < 1 || port > 65535) {
            fail("Port out of range for " + flag + ": " + text);
        }
        return port;
    }

    /** Prints a usage error and exits non-zero so callers can detect the failure. */
    private static void fail(String message) {
        System.err.println(message);
        System.err.println(USAGE);
        System.exit(1);
    }
}
