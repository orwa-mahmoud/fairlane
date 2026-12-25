"""What the operating system was told about a connection."""

import socket
from typing import Any


def longest_silence(connection: Any) -> float:
    """Return the seconds until the system ends a driver's connection to a vanished server."""
    connected: socket.socket = connection._transport.get_extra_info("socket")
    if not connected.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE):
        return float("inf")
    names = ("TCP_KEEPIDLE", "TCP_KEEPALIVE")  # The second is what macOS calls it.
    idle = next(getattr(socket, name) for name in names if hasattr(socket, name))
    first, pause, times = (
        connected.getsockopt(socket.IPPROTO_TCP, option)
        for option in (idle, socket.TCP_KEEPINTVL, socket.TCP_KEEPCNT)
    )
    return first + pause * times
