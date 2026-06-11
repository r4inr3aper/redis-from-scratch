# connection.py — networking loop
#
# Responsibilities:
#   1. Read raw bytes from the socket
#   2. Parse RESP into token lists
#   3. Manage per-connection transaction state (MULTI / EXEC)
#   4. Special-case blocking commands (BLPOP, XREAD BLOCK) that must park
#      the thread and cannot return bytes immediately
#   5. For every other command: call execute_command() and sendall() the result
#
# Nothing in this file contains command-specific business logic.

import threading

import resp as r
import store as st
from commands import execute_command


# ---------------------------------------------------------------------------
# Blocking command helpers
# (These are the only places where a handler touches the socket directly,
#  because they need to park the connection thread.)
# ---------------------------------------------------------------------------

def _handle_blpop(res: list[str], connection) -> None:
    key = res[1]
    block_time = float(res[2])

    # Data already available — serve immediately.
    if key in st.store and len(st.store[key]) > 0:
        val = st.store[key].pop(0)
        connection.sendall(
            b"*2\r\n"
            + r.bulk_string(key)
            + r.bulk_string(val)
        )
        return

    # No data — register as a waiter.
    if key not in st.waiting_connections:
        st.waiting_connections[key] = []
    st.waiting_connections[key].append(connection)

    if block_time > 0:
        def _timeout(k=key, conn=connection):
            if k in st.waiting_connections and conn in st.waiting_connections[k]:
                st.waiting_connections[k].remove(conn)
                conn.sendall(r.null_array())
        threading.Timer(block_time, _timeout).start()


def _handle_xread_block(res: list[str], connection) -> None:
    block_time = int(res[2])
    key = res[4]
    start_id = res[5]

    # Resolve "$" to the current last ID of the stream.
    if start_id == "$":
        if key in st.stream and st.stream[key]:
            start_id = st.stream[key][-1]["id"]
        else:
            start_id = "0-0"

    # Check if there is already data past start_id.
    from commands import _parse_stream_id, _build_xrange_response
    start_t, start_s = _parse_stream_id(start_id)
    matches = [
        e for e in st.stream.get(key, [])
        if _parse_stream_id(e["id"]) > (start_t, start_s)
    ]

    if matches:
        response = (
            b"*1\r\n"
            b"*2\r\n"
            + r.bulk_string(key)
            + _build_xrange_response(matches)
        )
        connection.sendall(response)
        return

    # No data yet — register as a waiter.
    if key not in st.waiting_xread:
        st.waiting_xread[key] = []
    st.waiting_xread[key].append((connection, start_id))

    if block_time > 0:
        def _timeout(k=key, conn=connection, sid=start_id):
            if k in st.waiting_xread:
                for item in st.waiting_xread[k][:]:
                    if item == (conn, sid):
                        st.waiting_xread[k].remove(item)
                        conn.sendall(r.null_array())
                        break
        threading.Timer(block_time / 1000, _timeout).start()


# ---------------------------------------------------------------------------
# Main connection loop
# ---------------------------------------------------------------------------

def handle_connection(connection) -> None:
    is_multi = False
    transaction_queue: list[list[str]] = []

    while True:
        data = connection.recv(1024)
        if not data:
            break

        res = r.parse_resp(data)
        if not res:
            continue

        cmd = res[0].upper()

        # ── Transaction control ──────────────────────────────────────────────
        # MULTI, EXEC (and future DISCARD) are never queued themselves.

        if cmd == "MULTI":
            if is_multi:
                connection.sendall(r.error("ERR MULTI calls can not be nested"))
            else:
                is_multi = True
                connection.sendall(r.simple_string("OK"))
            continue

        if cmd == "EXEC":
            if not is_multi:
                connection.sendall(r.error("ERR EXEC without MULTI"))
            else:
                is_multi = False
                # Execute every queued command and collect results.
                results = [execute_command(queued) for queued in transaction_queue]
                transaction_queue.clear()
                # Wrap results in a RESP array.
                connection.sendall(
                    f"*{len(results)}\r\n".encode() + b"".join(results)
                )
            continue

        if cmd == "DISCARD":
            if not is_multi:
                connection.sendall(r.error("ERR DISCARD without MULTI"))
            else:
                is_multi = False
                transaction_queue.clear()
                connection.sendall(r.simple_string("OK"))
            continue
            

        # ── Queue if inside a MULTI block ────────────────────────────────────

        if is_multi:
            transaction_queue.append(res)
            connection.sendall(b"+QUEUED\r\n")
            continue

        # ── Blocking commands (cannot return bytes, must park thread) ────────

        if cmd == "BLPOP":
            _handle_blpop(res, connection)
            continue

        if cmd == "XREAD" and len(res) > 1 and res[1].upper() == "BLOCK":
            _handle_xread_block(res, connection)
            continue

        # ── Normal dispatch ──────────────────────────────────────────────────

        connection.sendall(execute_command(res))
