# Redis Server (Java)

[![CI](https://github.com/pal07aman/MyRedis-Java/actions/workflows/ci.yml/badge.svg)](https://github.com/pal07aman/MyRedis-Java/actions/workflows/ci.yml)

A from-scratch implementation of a Redis server in Java 24 — RESP2 protocol, an
in-memory keyspace with expiry, RDB snapshot loading, transactions, blocking
reads, and master/replica replication. No third-party runtime dependencies: the
protocol parser, the keyspace, and the replication handshake are all hand-built
on `java.net` sockets.

Built against the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis)
challenge, and verified with the real `redis-cli`.

---

## Quick start

Requires JDK 24+ and Maven.

```sh
mvn -B package                       # build (runs the test suite)
./your_program.sh                    # start on the default port 6379
./your_program.sh --port 6380        # or pick a port
```

Then talk to it with the real Redis client:

```sh
$ redis-cli -p 6379
127.0.0.1:6379> SET greeting "hello" PX 10000
OK
127.0.0.1:6379> GET greeting
"hello"
127.0.0.1:6379> TYPE greeting
string
127.0.0.1:6379> RPUSH tasks a b c
(integer) 3
127.0.0.1:6379> LRANGE tasks 0 -1
1) "a"
2) "b"
3) "c"
```

### Flags

| Flag | Default | Purpose |
| --- | --- | --- |
| `--port <n>` | `6379` | Port to listen on |
| `--dir <path>` | `.` | Directory containing the RDB file |
| `--dbfilename <name>` | `dump.rdb` | RDB file name |
| `--replicaof "<host> <port>"` | — | Start as a replica of the given master |

`--replicaof` accepts both the quoted single-argument form and the two-argument
`--replicaof <host> <port>` spelling used by real `redis-server`.

---

## Architecture

```
                    ┌──────────────┐
   TCP clients ───► │     Main     │  arg parsing, RDB load, accept loop
                    └──────┬───────┘
                           │ one thread per connection
                    ┌──────▼───────┐      ┌──────────┐
                    │ ClientHandler│◄────►│   Resp   │  RESP2 codec
                    └──────┬───────┘      └──────────┘
                           │
                    ┌──────▼───────┐      ┌──────────┐
                    │ ServerState  │─────►│  Store   │  keyspace + expiry
                    │  (shared)    │      └──────────┘
                    └──────┬───────┘            ▲
                           │                    │
              ┌────────────┴───────┐      ┌─────┴──────┐
              │  replica registry  │      │ RdbLoader  │  snapshot reader
              │  (propagate/WAIT)  │      └────────────┘
              └────────────────────┘
                           ▲
                    ┌──────┴───────┐
                    │ ReplicaClient│  replica side: handshake + apply
                    └──────────────┘
```

| File | Responsibility |
| --- | --- |
| [`Main.java`](src/main/java/Main.java) | Startup: flags, RDB load, replica bootstrap, accept loop, graceful shutdown |
| [`ClientHandler.java`](src/main/java/ClientHandler.java) | Per-connection loop and command dispatch |
| [`Resp.java`](src/main/java/Resp.java) | RESP2 encode/decode; byte-counting stream for replication offsets |
| [`Store.java`](src/main/java/Store.java) | Keyspace: strings, lists, streams, lazy expiry |
| [`ServerState.java`](src/main/java/ServerState.java) | Shared config, replication IDs/offsets, connected-replica registry |
| [`RdbLoader.java`](src/main/java/RdbLoader.java) | RDB file parser (header, aux fields, string values, expiries) |
| [`ReplicaClient.java`](src/main/java/ReplicaClient.java) | Replica side: handshake with master, then apply propagated writes |

**Concurrency model.** Thread-per-connection off a cached pool. `Store` guards
mutations with `synchronized` over a `ConcurrentHashMap`; the replica registry is
a `CopyOnWriteArrayList` (iteration during propagation vastly outnumbers
registration); replication offsets are an `AtomicLong`.

**Binary safety.** All strings are encoded/decoded as ISO-8859-1, so arbitrary
byte values survive a round trip while still being handled as Java `String`.

---

## Supported commands

**Connection & server**
`PING` · `ECHO` · `CONFIG GET` (`dir`, `dbfilename`) · `INFO replication`

**Strings & keyspace**
`SET` (with `EX` / `PX` / `EXAT` / `PXAT`) · `GET` · `DEL` · `EXISTS` · `INCR` ·
`TYPE` · `KEYS`

**Lists**
`RPUSH` · `LPUSH` · `LRANGE` (negative indices) · `LLEN` · `LPOP` (with count) ·
`BLPOP` (with timeout)

**Streams**
`XADD` (explicit, `<ms>-*`, and `*` IDs) · `XRANGE` (with `-` / `+`) ·
`XREAD` (with `BLOCK` and `$`)

**Transactions**
`MULTI` · `EXEC` · `DISCARD`

**Replication**
`REPLCONF` · `PSYNC` · `WAIT`

---

## Replication

The server runs as a master by default and becomes a replica when started with
`--replicaof`. Writes on the master are propagated to every connected replica;
`WAIT` blocks until the requested number of replicas has acknowledged the current
offset, or the timeout elapses.

The replica performs the standard handshake — `PING` → `REPLCONF listening-port`
→ `REPLCONF capa psync2` → `PSYNC ? -1` → receive RDB — then applies the command
stream from the master, tracking its byte offset so `REPLCONF ACK` reports
correctly.

### Try it

```sh
# terminal 1 — master
./your_program.sh --port 6379

# terminal 2 — replica
./your_program.sh --port 6380 --replicaof "localhost 6379"

# terminal 3
redis-cli -p 6379 SET city Bengaluru
redis-cli -p 6380 GET city          # -> "Bengaluru", replicated
redis-cli -p 6380 INFO replication  # -> role:slave
redis-cli -p 6379 WAIT 1 500        # -> (integer) 1
```

---

## Persistence

On startup the server reads `<dir>/<dbfilename>` if it exists, restoring string
keys along with their expiries. The parser covers the RDB header, auxiliary
fields, the database selector, resize hints, length-prefixed and integer-encoded
strings, and both second (`0xFD`) and millisecond (`0xFC`) expiry opcodes. Keys
whose expiry has already elapsed are dropped on access.

A missing snapshot is treated as a normal first run; a corrupt one is reported
without crashing startup.

---

## Testing

```sh
mvn -B test                  # 72 JUnit 5 tests
python3 test_client.py 6379  # end-to-end smoke test against a running server
```

The unit tests cover the pieces with real logic in them:

- **`RespTest`** — array and inline command parsing, protocol errors, fragmented
  bulk strings arriving across `read()` calls, binary-safe round trips, and the
  byte counter that drives replication offsets.
- **`StoreTest`** — expiry visibility across `GET`/`EXISTS`/`TYPE`/`KEYS`, `INCR`
  edge cases, negative and out-of-range `LRANGE` bounds, list deletion when
  emptied, and `WRONGTYPE` rejection.
- **`RdbLoaderTest`** — hand-built RDB fixtures covering string entries, both
  expiry opcodes, integer encoding, EOF handling, and corrupt/missing files.
- **`ClientHandlerTest`** — drives the dispatch loop over in-memory streams:
  malformed arguments answer with `-ERR` and keep the connection open, failing
  commands inside `EXEC` become error entries, and rejected writes are never
  propagated to replicas.

---

## Known limitations

Deliberately scoped to the challenge; the notable gaps:

- `KEYS` ignores its pattern argument and always returns every key.
- `CONFIG GET` only knows `dir` and `dbfilename`, and there is no `CONFIG SET`.
- The RDB loader reads string values only — lists, sets, hashes and streams in a
  snapshot are not restored — and there is no RDB *writing* (no `SAVE`/`BGSAVE`).
  A replica also discards the RDB payload it receives from its master.
- No pub/sub: `SUBSCRIBE` is accepted by the dispatcher but returns an error.
- `BLPOP` and blocking `XREAD` poll on a 50 ms interval rather than parking on a
  condition variable.
- A replica that loses its master does not reconnect.
- `ClientHandler` is a single large class; the command families would be better
  split behind a command registry.

---

<sub>Scaffolded from the [CodeCrafters](https://codecrafters.io) "Build Your Own Redis" challenge.</sub>
