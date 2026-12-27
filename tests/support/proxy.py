"""A TCP relay that a test can cut, so that no shared server has to be restarted."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager


class Proxy:
    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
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
        await asyncio.gather(
            _relay(reader, far_writer),
            self._from_server(far_reader, writer),
            return_exceptions=True,
        )
        self._open -= {writer, far_writer}

    async def _from_server(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            while data := await reader.read(65536):
                if self._holding:
                    continue
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()


async def _relay(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


@asynccontextmanager
async def proxy_to(host: str, port: int) -> AsyncIterator[Proxy]:
    proxy = Proxy(host, port)
    server = await asyncio.start_server(proxy.accept, "127.0.0.1", 0)
    proxy.port = server.sockets[0].getsockname()[1]
    try:
        yield proxy
    finally:
        proxy.cut()
        server.close()
        await server.wait_closed()
