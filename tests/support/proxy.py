"""A TCP relay that a test can cut, so that no shared server has to be restarted."""

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Protocol


class Wire(Protocol):
    """Sees the bytes of one connection through the relay."""

    def from_client(self, data: bytes) -> None:
        """Take bytes the client sent."""

    def from_server(self, data: bytes) -> None:
        """Take bytes the server sent."""


class Proxy:
    def __init__(self, host: str, port: int, watch: Callable[[], Wire] | None = None) -> None:
        self._target = (host, port)
        self._watch = watch
        self._open: set[asyncio.StreamWriter] = set()
        self._reachable = True
        self._holding = False
        self.port = 0

    def cut(self) -> None:
        """Drop every connection and refuse new ones."""
        self._reachable = False
        self._holding = False
        for writer in self._open:
            writer.close()

    def restore(self) -> None:
        self._reachable = True

    def hold(self) -> None:
        """Keep what the server says, so a test can drop the path before the client hears it."""
        self._holding = True

    async def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not self._reachable:
            writer.close()
            return
        far_reader, far_writer = await asyncio.open_connection(*self._target)
        self._open |= {writer, far_writer}
        wire = None if self._watch is None else self._watch()
        await asyncio.gather(
            _relay(reader, far_writer, None if wire is None else wire.from_client),
            _relay(far_reader, writer, None if wire is None else wire.from_server),
            return_exceptions=True,
        )
        self._open -= {writer, far_writer}


async def _relay(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    seen: Callable[[bytes], None] | None = None,
) -> None:
    try:
        while data := await reader.read(65536):
            if seen is not None:
                seen(data)
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


@asynccontextmanager
async def proxy_to(
    host: str, port: int, *, watch: Callable[[], Wire] | None = None
) -> AsyncIterator[Proxy]:
    proxy = Proxy(host, port, watch)
    server = await asyncio.start_server(proxy.accept, "127.0.0.1", 0)
    proxy.port = server.sockets[0].getsockname()[1]
    try:
        yield proxy
    finally:
        proxy.cut()
        server.close()
        await server.wait_closed()
