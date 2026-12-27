"""A stream of its own that takes published events."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import override
from urllib.parse import urlparse
from uuid import uuid4

from nats.js.errors import NotFoundError

from fairlane.brokers import JetStreamSubject, Nats
from fairlane.infrastructure.brokers.jetstream.connection import connect
from support.brokers import DestinationUnderTest
from support.proxy import Proxy, proxy_to


class Destination(DestinationUnderTest):
    """A JetStream stream that belongs to one test."""

    destination: JetStreamSubject

    def __init__(self, server: Nats, prefix: str, stream: str, url: str, proxy: Proxy) -> None:
        self.destination = JetStreamSubject(server=server, prefix=prefix)
        self.prefix = prefix
        self.stream = stream
        self.url = url
        self._proxy = proxy

    @override
    async def arrived(self, stream: str | None = None) -> list[bytes]:
        client = await connect(direct(self.url))
        try:
            manager = client.jsm()
            name = stream or self.stream
            info = await manager.stream_info(name)
            if info.state.messages == 0:
                return []
            bodies: list[bytes] = []
            for sequence in range(info.state.first_seq, info.state.last_seq + 1):
                try:
                    message = await manager.get_msg(name, seq=sequence)
                except NotFoundError:
                    continue
                if message.data is not None:
                    bodies.append(message.data)
            return bodies
        finally:
            await client.close()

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
    parsed = urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 4222
    async with proxy_to(host, port) as proxy:
        prefix = f"e{uuid4().hex}"
        stream = f"E{uuid4().hex}"
        keeper = await connect(direct(url))
        try:
            await keeper.jsm().add_stream(
                name=stream,
                subjects=[f"{prefix}.>"],
                storage="memory",
                duplicate_window=2.0,
            )
            yield Destination(
                Nats(
                    servers=[f"{parsed.scheme}://127.0.0.1:{proxy.port}"],
                    user=parsed.username,
                    password=parsed.password,
                ),
                prefix,
                stream,
                url,
                proxy,
            )
        finally:
            try:
                await keeper.jsm().delete_stream(stream)
            finally:
                await keeper.close()


def direct(url: str) -> Nats:
    parsed = urlparse(url)
    return Nats(servers=[url], user=parsed.username, password=parsed.password)
