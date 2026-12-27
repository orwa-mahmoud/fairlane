"""A stream of its own that takes published events."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import override
from uuid import uuid4

from fairlane.brokers import JetStreamSubject
from support.brokers import DestinationUnderTest
from support.brokers.jetstream.server import (
    add_stream,
    bodies,
    connected,
    delete_stream,
    host_and_port,
    settings,
    through,
)
from support.proxy import Proxy, proxy_to


class Destination(DestinationUnderTest):
    """A JetStream stream that belongs to one test."""

    destination: JetStreamSubject

    def __init__(self, server_url: str, prefix: str, stream: str, url: str, proxy: Proxy) -> None:
        self.destination = JetStreamSubject(server=settings(server_url), prefix=prefix)
        self.prefix = prefix
        self.stream = stream
        self.url = url
        self._proxy = proxy

    @override
    async def arrived(self, stream: str | None = None) -> list[bytes]:
        async with connected(self.url) as client:
            return await bodies(client, stream or self.stream)

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._proxy.cut()
        try:
            yield
        finally:
            self._proxy.restore()


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[DestinationUnderTest]:
    host, port = host_and_port(url)
    async with proxy_to(host, port) as proxy:
        prefix = f"e{uuid4().hex}"
        stream = f"E{uuid4().hex}"
        async with connected(url) as keeper:
            await add_stream(
                keeper,
                stream,
                [f"{prefix}.>"],
                duplicate_window=2.0,
            )
            try:
                yield Destination(through(url, proxy.port), prefix, stream, url, proxy)
            finally:
                await delete_stream(keeper, stream)
