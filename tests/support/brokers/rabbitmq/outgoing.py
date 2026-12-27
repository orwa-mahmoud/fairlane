"""The events that RabbitMQ was sent."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import override
from urllib.parse import urlsplit
from uuid import uuid4

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractQueue
from yarl import URL

from fairlane.brokers import RabbitExchange, RabbitMQ
from support.brokers import DestinationUnderTest


class _Relay:
    """Sits between the bridge and RabbitMQ so a test can hold confirms or cut the path."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._open: set[asyncio.StreamWriter] = set()
        self._reachable = True
        self._holding = False
        self._held: list[tuple[asyncio.StreamWriter, bytes]] = []
        self.port = 0

    def cut(self) -> None:
        self._reachable = False
        self._holding = False
        self._held.clear()
        for writer in self._open:
            writer.close()

    def restore(self) -> None:
        self._reachable = True

    def hold(self) -> None:
        self._holding = True

    async def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not self._reachable:
            writer.close()
            return
        far_reader, far_writer = await asyncio.open_connection(*self._target)
        self._open |= {writer, far_writer}
        await asyncio.gather(
            self._to_broker(reader, far_writer),
            self._to_bridge(far_reader, writer),
            return_exceptions=True,
        )
        self._open -= {writer, far_writer}

    async def _to_broker(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()

    async def _to_bridge(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                if self._holding:
                    self._held.append((writer, data))
                    continue
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()


class Destination(DestinationUnderTest):
    def __init__(
        self,
        destination: RabbitExchange,
        queue: AbstractQueue,
        channel: AbstractChannel,
        relay: _Relay,
        bodies: list[bytes],
    ) -> None:
        self.destination = destination
        self.queue = queue
        self._channel = channel
        self._relay = relay
        self._bodies = bodies

    @override
    async def arrived(self) -> list[bytes]:
        while True:
            message = await self.queue.get(fail=False, no_ack=True)
            if message is None:
                return list(self._bodies)
            self._bodies.append(message.body)

    def hold_confirms(self) -> None:
        self._relay.hold()

    def drop(self) -> None:
        self._relay.cut()

    def restore(self) -> None:
        self._relay.restore()

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._relay.cut()
        try:
            yield
        finally:
            self._relay.restore()

    async def bind(self) -> None:
        exchange = await self._channel.get_exchange(self.destination.name)
        await self.queue.bind(exchange, routing_key="#")

    async def unbind(self) -> None:
        exchange = await self._channel.get_exchange(self.destination.name)
        await self.queue.unbind(exchange, routing_key="#")

    async def queued(self) -> int:
        found = await self._channel.declare_queue(self.destination.name, passive=True)
        result = found.declaration_result
        return 0 if result is None or result.message_count is None else result.message_count


def _through(url: str, port: int) -> str:
    return str(URL(url).with_host("127.0.0.1").with_port(port))


def _broker(url: str) -> tuple[str, int]:
    parsed = urlsplit(url)
    port = parsed.port or (5671 if parsed.scheme == "amqps" else 5672)
    return parsed.hostname or "127.0.0.1", port


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[Destination]:
    host, port = _broker(url)
    relay = _Relay(host, port)
    server = await asyncio.start_server(relay.accept, "127.0.0.1", 0)
    relay.port = server.sockets[0].getsockname()[1]
    name = f"fairlane-{uuid4()}"
    connection = await aio_pika.connect(url)
    channel = await connection.channel()
    exchange = await channel.declare_exchange(name, aio_pika.ExchangeType.TOPIC, durable=True)
    queue = await channel.declare_queue(name, durable=True)
    await queue.bind(exchange, routing_key="#")
    destination = Destination(
        RabbitExchange(server=RabbitMQ(url=_through(url, relay.port)), name=name),
        queue,
        channel,
        relay,
        [],
    )
    try:
        yield destination
    finally:
        relay.cut()
        server.close()
        await server.wait_closed()
        await channel.queue_delete(name)
        await channel.exchange_delete(name)
        await connection.close()
