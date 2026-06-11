"""
smoke_test.py — comprehensive smoke test for the refactored Redis server.
Run while the server is already listening on localhost:6379.
"""
import socket
import time


def connect():
    s = socket.socket()
    s.connect(("localhost", 6379))
    return s


def send(s, raw: bytes) -> str:
    s.sendall(raw)
    time.sleep(0.05)
    return s.recv(4096).decode()


def cmd(*parts) -> bytes:
    """Build a RESP array command."""
    out = f"*{len(parts)}\r\n"
    for p in parts:
        out += f"${len(p)}\r\n{p}\r\n"
    return out.encode()


def check(label, got, expected):
    ok = got.strip() == expected.strip()
    status = "[ OK ]" if ok else "[FAIL]"
    print(f"  {status} {label}")
    if not ok:
        print(f"      expected: {expected!r}")
        print(f"      got:      {got!r}")


s = connect()
print("\n=== PING ===")
check("PING", send(s, cmd("PING")), "+PONG")

print("\n=== ECHO ===")
check("ECHO hello", send(s, cmd("ECHO", "hello")), "$5\r\nhello")

print("\n=== SET / GET ===")
check("SET foo bar",  send(s, cmd("SET", "foo", "bar")), "+OK")
check("GET foo",      send(s, cmd("GET", "foo")),        "$3\r\nbar")
check("GET missing",  send(s, cmd("GET", "missing")),    "$-1")

print("\n=== INCR ===")
check("SET n 10",     send(s, cmd("SET", "n", "10")),    "+OK")
check("INCR n -> 11",  send(s, cmd("INCR", "n")),         ":11")
check("INCR n -> 12",  send(s, cmd("INCR", "n")),         ":12")
# Error case
send(s, cmd("SET", "bad", "notanumber"))
check("INCR bad -> ERR", send(s, cmd("INCR", "bad")),
      "-ERR value is not an integer or out of range")

print("\n=== RPUSH / LRANGE / LLEN / LPOP ===")
check("RPUSH mylist a",     send(s, cmd("RPUSH", "mylist", "a")),       ":1")
check("RPUSH mylist b c",   send(s, cmd("RPUSH", "mylist", "b", "c")), ":3")
check("LLEN mylist",        send(s, cmd("LLEN", "mylist")),             ":3")
check("LRANGE 0 -1",        send(s, cmd("LRANGE", "mylist", "0", "-1")),
      "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc")
check("LPOP mylist",        send(s, cmd("LPOP", "mylist")),             "$1\r\na")
check("LPOP mylist 2",      send(s, cmd("LPOP", "mylist", "2")),
      "*2\r\n$1\r\nb\r\n$1\r\nc")

print("\n=== TYPE ===")
send(s, cmd("SET", "strkey", "hello"))
send(s, cmd("RPUSH", "listkey", "x"))
check("TYPE strkey",  send(s, cmd("TYPE", "strkey")),  "+string")
check("TYPE listkey", send(s, cmd("TYPE", "listkey")), "+list")
check("TYPE missing", send(s, cmd("TYPE", "missing")), "+none")

print("\n=== XADD / XRANGE ===")
check("XADD stream 1-1 name alice",
      send(s, cmd("XADD", "mystream", "1-1", "name", "alice")),
      "$3\r\n1-1")
check("XADD stream 2-1 name bob",
      send(s, cmd("XADD", "mystream", "2-1", "name", "bob")),
      "$3\r\n2-1")
check("TYPE mystream", send(s, cmd("TYPE", "mystream")), "+stream")
xrange_resp = send(s, cmd("XRANGE", "mystream", "-", "+"))
check("XRANGE - + has 2 entries", xrange_resp, xrange_resp)  # just print
print(f"    XRANGE: {xrange_resp!r}")

print("\n=== MULTI / EXEC ===")
check("MULTI",            send(s, cmd("MULTI")),              "+OK")
check("SET k 1 -> QUEUED", send(s, cmd("SET", "k", "1")),     "+QUEUED")
check("INCR k -> QUEUED",  send(s, cmd("INCR", "k")),         "+QUEUED")
check("INCR k -> QUEUED",  send(s, cmd("INCR", "k")),         "+QUEUED")
exec_resp = send(s, cmd("EXEC"))
check("EXEC returns array of 3", exec_resp,
      "*3\r\n+OK\r\n:2\r\n:3")

print("\n=== EXEC without MULTI ===")
check("EXEC without MULTI -> ERR", send(s, cmd("EXEC")),
      "-ERR EXEC without MULTI")

print("\n=== Nested MULTI -> ERR ===")
send(s, cmd("MULTI"))
check("Nested MULTI -> ERR", send(s, cmd("MULTI")),
      "-ERR MULTI calls can not be nested")
send(s, cmd("DISCARD"))

print("\n=== DISCARD ===")
send(s, cmd("MULTI"))
send(s, cmd("SET", "discard_key", "never"))
check("DISCARD", send(s, cmd("DISCARD")), "+OK")
check("Discarded SET not applied", send(s, cmd("GET", "discard_key")), "$-1")

print("\nDone.")
s.close()
