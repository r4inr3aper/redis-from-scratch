# store.py — shared mutable state
# All modules import from here so there is one source of truth.

from typing import Any

# Key → str | list  (strings and Redis lists)
store: dict[str, Any] = {}

# Key → list of stream-entry dicts {"id": str, "fields": list[str]}
stream: dict[str, list] = {}

# BLPOP waiters:  key → [connection, ...]
waiting_connections: dict[str, list] = {}

# XREAD BLOCK waiters:  key → [(connection, start_id), ...]
waiting_xread: dict[str, list] = {}
