# commands.py — command handlers, dispatch table, and execute_command()
#
# Design rules:
#   • Every handler receives the full parsed token list (res) and returns bytes.
#   • Handlers never call connection.sendall() — that is the connection loop's job.
#   • Blocking commands (BLPOP, XREAD BLOCK) need access to the socket and are
#     handled separately in connection.py; they are NOT in the COMMANDS table.
#   • execute_command() is the single entry-point used by both the normal path
#     and EXEC (transaction replay).

import threading
import time

import resp
import store as st


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_stream_id(id_: str, is_end: bool = False) -> tuple[int, int]:
    if id_ == "-":
        return (-1, -1)
    if id_ == "+":
        return (999_999_999, 999_999_999)
    if "-" not in id_:
        if is_end:
            return (int(id_), 999_999_999)
        return (int(id_), 0)
    t, s = id_.split("-")
    return (int(t), int(s))


def _build_xrange_response(matches: list) -> bytes:
    """Encode a list of stream entries as a RESP array."""
    parts = []
    for entry in matches:
        entry_id = entry["id"]
        fields = entry["fields"]
        field_parts = [resp.bulk_string(f) for f in fields]
        parts.append(
            b"*2\r\n"
            + resp.bulk_string(entry_id)
            + f"*{len(fields)}\r\n".encode()
            + b"".join(field_parts)
        )
    return f"*{len(parts)}\r\n".encode() + b"".join(parts)


# ---------------------------------------------------------------------------
# String commands
# ---------------------------------------------------------------------------

def handle_ping(res: list[str]) -> bytes:
    if len(res) > 1:
        return resp.bulk_string(res[1])
    return resp.simple_string("PONG")


def handle_echo(res: list[str]) -> bytes:
    return resp.bulk_string(res[1])


def handle_set(res: list[str]) -> bytes:
    key = res[1]
    value = res[2]
    st.store[key] = value
    if len(res) > 3:
        option = res[3].upper()
        expiration_time = int(res[4])
        if option == "EX":
            delay = expiration_time
        elif option == "PX":
            delay = expiration_time / 1000
        else:
            delay = None
        if delay is not None:
            # Use a default-argument capture to avoid the late-binding closure bug.
            threading.Timer(delay, lambda k=key: st.store.pop(k, None)).start()
    return resp.simple_string("OK")


def handle_get(res: list[str]) -> bytes:
    key = res[1]
    value = st.store.get(key)
    if value is None:
        return resp.null_bulk()
    if not isinstance(value, str):
        return resp.error("WRONGTYPE Operation against a key holding the wrong kind of value")
    return resp.bulk_string(value)


def handle_incr(res: list[str]) -> bytes:
    key = res[1]
    raw = st.store.get(key, "0")
    try:
        val = int(raw)
    except (ValueError, TypeError):
        return resp.error("ERR value is not an integer or out of range")
    val += 1
    st.store[key] = str(val)
    return resp.integer(val)


# ---------------------------------------------------------------------------
# List commands
# ---------------------------------------------------------------------------

def handle_rpush(res: list[str]) -> bytes:
    key = res[1]
    values = res[2:]
    if key not in st.store:
        st.store[key] = []
    elif not isinstance(st.store[key], list):
        return resp.error("WRONGTYPE Operation against a key holding the wrong kind of value")
    for v in values:
        st.store[key].append(v)
    length = len(st.store[key])
    # Wake up any BLPOP waiter.
    if key in st.waiting_connections and st.waiting_connections[key]:
        conn = st.waiting_connections[key].pop(0)
        popped = st.store[key].pop(0)
        conn.sendall(
            b"*2\r\n"
            + resp.bulk_string(key)
            + resp.bulk_string(popped)
        )
    return resp.integer(length)


def handle_lpush(res: list[str]) -> bytes:
    key = res[1]
    values = res[2:]
    if key not in st.store:
        st.store[key] = []
    elif not isinstance(st.store[key], list):
        return resp.error("WRONGTYPE Operation against a key holding the wrong kind of value")
    for v in values:
        st.store[key].insert(0, v)
    return resp.integer(len(st.store[key]))


def handle_lrange(res: list[str]) -> bytes:
    key = res[1]
    start = int(res[2])
    stop = int(res[3])
    if key not in st.store:
        return resp.empty_array()
    lst = st.store[key]
    if not isinstance(lst, list):
        return resp.error("WRONGTYPE Operation against a key holding the wrong kind of value")
    length = len(lst)
    if start < 0:
        start = length + start
    if stop < 0:
        stop = length + stop
    start = max(start, 0)
    stop = min(stop, length - 1)
    values = lst[start:stop + 1]
    return resp.array([resp.bulk_string(v) for v in values])


def handle_llen(res: list[str]) -> bytes:
    key = res[1]
    if key not in st.store:
        return resp.integer(0)
    lst = st.store[key]
    if not isinstance(lst, list):
        return resp.error("WRONGTYPE Operation against a key holding the wrong kind of value")
    return resp.integer(len(lst))


def handle_lpop(res: list[str]) -> bytes:
    key = res[1]
    if key not in st.store or len(st.store[key]) == 0:
        return resp.null_bulk()
    lst = st.store[key]
    if not isinstance(lst, list):
        return resp.error("WRONGTYPE Operation against a key holding the wrong kind of value")
    if len(res) > 2:
        num = int(res[2])
        items = []
        for _ in range(min(num, len(lst))):
            items.append(resp.bulk_string(lst.pop(0)))
        return resp.array(items)
    else:
        value = lst.pop(0)
        return resp.bulk_string(value)


# ---------------------------------------------------------------------------
# Type command
# ---------------------------------------------------------------------------

def handle_type(res: list[str]) -> bytes:
    key = res[1]
    if key in st.stream:
        return resp.simple_string("stream")
    if key not in st.store:
        return resp.simple_string("none")
    value = st.store[key]
    if isinstance(value, list):
        return resp.simple_string("list")
    return resp.simple_string("string")


# ---------------------------------------------------------------------------
# Stream commands
# ---------------------------------------------------------------------------

def handle_xadd(res: list[str]) -> bytes:
    key = res[1]
    id_ = res[2]
    fields = res[3:]

    # Auto-generate full ID
    if id_ == "*":
        if key not in st.stream:
            st.stream[key] = []
        unix_time = int(time.time() * 1000)
        seqnum = 0
        if st.stream[key]:
            last_t, last_s = _parse_stream_id(st.stream[key][-1]["id"])
            if last_t == unix_time:
                seqnum = last_s + 1
        id_ = f"{unix_time}-{seqnum}"

    # Auto-generate sequence number
    elif id_.endswith("-*"):
        timepart = int(id_.split("-")[0])
        if key not in st.stream:
            st.stream[key] = []
        seqnum = 1 if timepart == 0 else 0
        if st.stream[key]:
            last_t, last_s = _parse_stream_id(st.stream[key][-1]["id"])
            if last_t == timepart:
                seqnum = last_s + 1
        id_ = f"{timepart}-{seqnum}"

    # Validate explicit ID
    timepart_s, seqnum_s = id_.split("-")
    timepart = int(timepart_s)
    seqnum = int(seqnum_s)

    if timepart == 0 and seqnum <= 0:
        return resp.error("ERR The ID specified in XADD must be greater than 0-0")

    if key not in st.stream:
        st.stream[key] = []

    if st.stream[key]:
        last_t, last_s = _parse_stream_id(st.stream[key][-1]["id"])
        if last_t > timepart or (last_t == timepart and last_s >= seqnum):
            return resp.error(
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
            )

    st.stream[key].append({"id": id_, "fields": fields})

    # Notify waiting XREAD BLOCK clients
    if key in st.waiting_xread:
        curr = _parse_stream_id(id_)
        for conn, start_id in st.waiting_xread[key][:]:
            if curr > _parse_stream_id(start_id):
                entry_resp = (
                    b"*1\r\n"
                    b"*2\r\n"
                    + resp.bulk_string(key)
                    + b"*1\r\n"
                    + b"*2\r\n"
                    + resp.bulk_string(id_)
                    + f"*{len(fields)}\r\n".encode()
                    + b"".join(resp.bulk_string(f) for f in fields)
                )
                conn.sendall(entry_resp)
                st.waiting_xread[key].remove((conn, start_id))

    return resp.bulk_string(id_)


def handle_xrange(res: list[str]) -> bytes:
    key = res[1]
    start = res[2]
    end = res[3]
    if key not in st.stream:
        return resp.empty_array()
    start_t, start_s = _parse_stream_id(start)
    end_t, end_s = _parse_stream_id(end, is_end=True)
    matches = [
        e for e in st.stream[key]
        if (start_t, start_s) <= _parse_stream_id(e["id"]) <= (end_t, end_s)
    ]
    return _build_xrange_response(matches)


def handle_xread(res: list[str]) -> bytes:
    """Non-blocking XREAD only. Blocking variant is in connection.py."""
    n = (len(res) - 2) // 2
    keys = res[2:2 + n]
    ids = res[2 + n:]
    all_matches = []
    for key, start in zip(keys, ids):
        start_t, start_s = _parse_stream_id(start)
        matches = [
            e for e in st.stream.get(key, [])
            if _parse_stream_id(e["id"]) > (start_t, start_s)
        ]
        all_matches.append((key, matches))

    parts = []
    for key, matches in all_matches:
        parts.append(
            b"*2\r\n"
            + resp.bulk_string(key)
            + _build_xrange_response(matches)
        )
    return f"*{len(parts)}\r\n".encode() + b"".join(parts)


# ---------------------------------------------------------------------------
# Dispatch table
# ---------------------------------------------------------------------------

COMMANDS: dict[str, callable] = {
    "PING":   handle_ping,
    "ECHO":   handle_echo,
    "SET":    handle_set,
    "GET":    handle_get,
    "INCR":   handle_incr,
    "RPUSH":  handle_rpush,
    "LPUSH":  handle_lpush,
    "LRANGE": handle_lrange,
    "LLEN":   handle_llen,
    "LPOP":   handle_lpop,
    "TYPE":   handle_type,
    "XADD":   handle_xadd,
    "XRANGE": handle_xrange,
    "XREAD":  handle_xread,
}


# ---------------------------------------------------------------------------
# Single command execution entry-point
# ---------------------------------------------------------------------------

def execute_command(res: list[str]) -> bytes:
    """
    Execute one parsed command and return RESP-encoded bytes.
    Never touches the socket — that is the caller's responsibility.
    Used by both the normal connection loop and EXEC (transaction replay).
    """
    cmd = res[0].upper()
    handler = COMMANDS.get(cmd)
    if handler is None:
        return resp.error(f"ERR unknown command '{cmd}'")
    return handler(res)
