# resp.py — RESP protocol helpers
# Pure functions: no state, no sockets.


def parse_resp(data: bytes) -> list[str]:
    """Parse raw RESP bytes into a flat list of string tokens."""
    text = data.decode()
    parts = text.split("\r\n")
    result = []
    for part in parts:
        if not part:
            continue
        if part.startswith("*") and len(part) > 1:
            continue
        if part.startswith("$") and len(part) > 1:
            continue
        result.append(part)
    return result


# ---------------------------------------------------------------------------
# Encoding helpers — all return bytes
# ---------------------------------------------------------------------------

def simple_string(msg: str) -> bytes:
    """Encode a RESP simple string:  +msg\r\n"""
    return f"+{msg}\r\n".encode()


def error(msg: str) -> bytes:
    """Encode a RESP error:  -msg\r\n"""
    return f"-{msg}\r\n".encode()


def integer(n: int) -> bytes:
    """Encode a RESP integer:  :n\r\n"""
    return f":{n}\r\n".encode()


def bulk_string(s: str) -> bytes:
    """Encode a RESP bulk string:  $len\r\nval\r\n"""
    return f"${len(s)}\r\n{s}\r\n".encode()


def null_bulk() -> bytes:
    """Encode a RESP null bulk string:  $-1\r\n"""
    return b"$-1\r\n"


def null_array() -> bytes:
    """Encode a RESP null array:  *-1\r\n"""
    return b"*-1\r\n"


def array(elements: list[bytes]) -> bytes:
    """Encode a RESP array from a list of already-encoded element bytes."""
    header = f"*{len(elements)}\r\n".encode()
    return header + b"".join(elements)


def empty_array() -> bytes:
    return b"*0\r\n"
