#!/usr/bin/env python3
"""Minimal RESP test client to verify the Redis clone behaves correctly."""
import socket
import time
import sys

HOST = "127.0.0.1"
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 6379

passed = 0
failed = 0


def encode(*parts):
    out = f"*{len(parts)}\r\n".encode()
    for p in parts:
        p = str(p)
        out += f"${len(p)}\r\n{p}\r\n".encode()
    return out


def connect():
    s = socket.create_connection((HOST, PORT))
    s.settimeout(5)
    return s


def send_recv(s, *parts):
    s.sendall(encode(*parts))
    time.sleep(0.05)
    return s.recv(65536)


def check(label, actual, expected):
    global passed, failed
    if actual == expected:
        passed += 1
        print(f"  PASS  {label}")
    else:
        failed += 1
        print(f"  FAIL  {label}\n        expected: {expected!r}\n        actual:   {actual!r}")


def main():
    s = connect()

    # PING
    check("PING", send_recv(s, "PING"), b"+PONG\r\n")
    # ECHO
    check("ECHO", send_recv(s, "ECHO", "hello"), b"$5\r\nhello\r\n")
    # SET / GET
    check("SET", send_recv(s, "SET", "foo", "bar"), b"+OK\r\n")
    check("GET", send_recv(s, "GET", "foo"), b"$3\r\nbar\r\n")
    check("GET missing", send_recv(s, "GET", "nope"), b"$-1\r\n")
    # SET with PX expiry
    send_recv(s, "SET", "temp", "x", "PX", "100")
    check("GET before expiry", send_recv(s, "GET", "temp"), b"$1\r\nx\r\n")
    time.sleep(0.2)
    check("GET after expiry", send_recv(s, "GET", "temp"), b"$-1\r\n")
    # DEL / EXISTS
    send_recv(s, "SET", "k1", "v1")
    check("EXISTS", send_recv(s, "EXISTS", "k1"), b":1\r\n")
    check("DEL", send_recv(s, "DEL", "k1"), b":1\r\n")
    check("EXISTS after DEL", send_recv(s, "EXISTS", "k1"), b":0\r\n")
    # INCR
    send_recv(s, "SET", "counter", "10")
    check("INCR existing", send_recv(s, "INCR", "counter"), b":11\r\n")
    check("INCR new", send_recv(s, "INCR", "fresh"), b":1\r\n")
    send_recv(s, "SET", "notnum", "abc")
    check("INCR non-int", send_recv(s, "INCR", "notnum"),
          b"-ERR value is not an integer or out of range\r\n")
    # TYPE
    check("TYPE string", send_recv(s, "TYPE", "foo"), b"+string\r\n")
    check("TYPE none", send_recv(s, "TYPE", "ghost"), b"+none\r\n")
    # Lists
    check("RPUSH", send_recv(s, "RPUSH", "mylist", "a", "b", "c"), b":3\r\n")
    check("LPUSH", send_recv(s, "LPUSH", "mylist", "z"), b":4\r\n")
    check("LLEN", send_recv(s, "LLEN", "mylist"), b":4\r\n")
    check("LRANGE", send_recv(s, "LRANGE", "mylist", "0", "-1"),
          b"*4\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n")
    check("LPOP", send_recv(s, "LPOP", "mylist"), b"$1\r\nz\r\n")
    check("TYPE list", send_recv(s, "TYPE", "mylist"), b"+list\r\n")
    # Streams
    check("XADD explicit", send_recv(s, "XADD", "stream1", "1-1", "field", "val"),
          b"$3\r\n1-1\r\n")
    check("XADD auto-seq", send_recv(s, "XADD", "stream1", "1-*", "f", "v"),
          b"$3\r\n1-2\r\n")
    check("XADD too small", send_recv(s, "XADD", "stream1", "1-1", "f", "v"),
          b"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n")
    check("TYPE stream", send_recv(s, "TYPE", "stream1"), b"+stream\r\n")
    # CONFIG
    check("CONFIG GET dir", send_recv(s, "CONFIG", "GET", "dir"),
          b"*2\r\n$3\r\ndir\r\n$1\r\n.\r\n")
    # INFO
    info = send_recv(s, "INFO", "replication")
    check("INFO role", b"role:master" in info, True)
    check("INFO replid len", b"master_replid:" in info and len(info) > 50, True)

    # Transactions
    t = connect()
    check("MULTI", send_recv(t, "MULTI"), b"+OK\r\n")
    check("queued SET", send_recv(t, "SET", "tx", "1"), b"+QUEUED\r\n")
    check("queued INCR", send_recv(t, "INCR", "tx"), b"+QUEUED\r\n")
    check("EXEC", send_recv(t, "EXEC"), b"*2\r\n+OK\r\n:2\r\n")
    check("GET after EXEC", send_recv(t, "GET", "tx"), b"$1\r\n2\r\n")
    t.close()

    s.close()
    print(f"\n{passed} passed, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
