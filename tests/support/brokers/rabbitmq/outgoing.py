"""The events that RabbitMQ was sent."""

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
from support.proxy import Proxy, proxy_to


class Destination(DestinationUnderTest):
    def __init__(
        self,
        destination: RabbitExchange,
        queue: AbstractQueue,
        channel: AbstractChannel,
        relay: Proxy,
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
    async with proxy_to(host, port) as relay:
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
            await channel.queue_delete(name)
            await channel.exchange_delete(name)
            await connection.close()
