"""A queue of its own on the RabbitMQ server of the tests."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, override
from unittest.mock import patch
from urllib.parse import quote, urlsplit, urlunsplit
from uuid import uuid4

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, IncomingMessage, Message

from fairlane.brokers import RabbitBinding, RabbitMQ, RabbitQueue
from support.brokers import QueueUnderTest
from support.proxy import Proxy, proxy_to

ROUTE = "order.paid"
QUEUE_ARGUMENTS: dict[str, Any] = {"x-queue-type": "classic"}
_ACK = IncomingMessage.ack


class Queue(QueueUnderTest):
    def __init__(
        self,
        *,
        direct: str,
        through_proxy: str,
        proxy: Proxy,
        name: str,
        exchange: str,
        acknowledged: list[int],
    ) -> None:
        self._direct = direct
        self._proxy = proxy
        self._acknowledged = acknowledged
        self._published = 0
        self.name = name
        self.exchange = exchange
        self.queue: RabbitQueue = RabbitQueue(
            server=RabbitMQ(url=through_proxy),
            name=name,
            create=RabbitBinding(exchange=exchange, routing_keys=[ROUTE, "order.*"]),
        )

    @override
    async def put(self, body: bytes, *, order: str | None = None) -> None:
        headers = {} if order is None else {"ordering_key": order}
        await _publish(self._direct, self.exchange, body, headers=headers)
        self._published += 1

    @override
    async def unconfirmed(self) -> int:
        return max(0, self._published - self._acknowledged[0])

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._proxy.cut()
        try:
            yield
        finally:
            self._proxy.restore()


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[QueueUnderTest]:
    parsed = urlsplit(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 5672
    name = f"fairlane-{uuid4()}"
    exchange = f"fairlane-{uuid4()}"
    await _prepare(url, name, exchange)
    acknowledged = [0]

    async def count_ack(message: IncomingMessage, multiple: bool = False) -> None:
        await _ACK(message, multiple)
        acknowledged[0] += 1

    async with proxy_to(host, port) as proxy:
        through = _with_address(url, "127.0.0.1", proxy.port)
        queue = Queue(
            direct=url,
            through_proxy=through,
            proxy=proxy,
            name=name,
            exchange=exchange,
            acknowledged=acknowledged,
        )
        try:
            with patch.object(IncomingMessage, "ack", count_ack):
                yield queue
        finally:
            await _remove(url, name, exchange)


def _with_address(url: str, host: str, port: int) -> str:
    parsed = urlsplit(url)
    user = parsed.username or ""
    password = parsed.password or ""
    auth = ""
    if user:
        auth = quote(user, safe="")
        if parsed.password is not None:
            auth += ":" + quote(password, safe="")
        auth += "@"
    return urlunsplit((parsed.scheme, f"{auth}{host}:{port}", parsed.path, parsed.query, ""))


async def _prepare(url: str, name: str, exchange: str) -> None:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        declared = await channel.declare_exchange(exchange, ExchangeType.TOPIC, durable=True)
        queue = await channel.declare_queue(name, durable=True, arguments=QUEUE_ARGUMENTS)
        await queue.bind(declared, ROUTE)
        await queue.bind(declared, "order.*")
    finally:
        await connection.close()


async def _publish(url: str, exchange: str, body: bytes, *, headers: dict[str, Any]) -> None:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        declared = await channel.get_exchange(exchange, ensure=False)
        await declared.publish(
            Message(
                body,
                delivery_mode=DeliveryMode.PERSISTENT,
                message_id=str(uuid4()),
                headers=headers,
            ),
            routing_key=ROUTE,
            mandatory=True,
        )
    finally:
        await connection.close()


async def _remove(url: str, queue: str, exchange: str) -> None:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        await channel.queue_delete(queue)
        await channel.exchange_delete(exchange)
    finally:
        await connection.close()
