"""Ends connections to a server that vanished, for example in a failover or a power cut.

Such a server closes nothing. Without a limit the operating system waits about a quarter of an hour
for it, and so does whoever uses the connection. A server that is busy still confirms what it
receives, so a slow statement is never cut off.
"""

import socket
from asyncio import BaseTransport
from typing import Final

SILENT_SECONDS: Final = 20
"""How long a server may confirm nothing before its connection ends."""
_ASK_AFTER_SECONDS: Final = 10
_ASK_TIMES: Final = 2
_OPTIONS: Final = {
    "TCP_KEEPIDLE": _ASK_AFTER_SECONDS,
    "TCP_KEEPALIVE": _ASK_AFTER_SECONDS,  # What macOS calls it.
    "TCP_KEEPINTVL": (SILENT_SECONDS - _ASK_AFTER_SECONDS) // _ASK_TIMES,
    "TCP_KEEPCNT": _ASK_TIMES,
    "TCP_USER_TIMEOUT": SILENT_SECONDS * 1000,  # For what was sent already. Only Linux has it.
}


def end_when_silent(transport: BaseTransport | None) -> None:
    """Limit how long the server at the other end of a connection may be silent."""
    found = None if transport is None else transport.get_extra_info("socket")
    if found is None or found.family not in (socket.AF_INET, socket.AF_INET6):
        return
    found.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    for name, value in _OPTIONS.items():
        if hasattr(socket, name):
            found.setsockopt(socket.IPPROTO_TCP, getattr(socket, name), value)
