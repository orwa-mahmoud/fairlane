"""A queue of its own on the RabbitMQ server of the tests."""

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, override
from urllib.parse import quote, urlsplit, urlunsplit
from uuid import uuid4

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from pamqp.commands import Basic
from pamqp.exceptions import UnmarshalingException
from pamqp.frame import unmarshal

from fairlane.brokers import RabbitBinding, RabbitMQ, RabbitQueue
from support.brokers import QueueUnderTest
from support.proxy import Proxy, Wire, proxy_to

ROUTE = "order.paid"
QUEUE_ARGUMENTS: dict[str, Any] = {"x-queue-type": "classic"}
_HEADER: bytes = b"AMQP"


class _Acks:
    """Counts messages the bridge has told RabbitMQ it may forget."""

    def __init__(self) -> None:
        self.acked = 0

    def wire(self) -> Wire:
        return _Wire(self)


class _Wire:
    def __init__(self, acks: _Acks) -> None:
        self._acks = acks
        self._from_client = bytearray()
        self._from_server = bytearray()
        self._held: dict[int, set[int]] = {}

    def from_client(self, data: bytes) -> None:
        self._read(self._from_client, data, self._client_frame)

    def from_server(self, data: bytes) -> None:
        self._read(self._from_server, data, self._server_frame)

    def _read(
        self,
        buffer: bytearray,
        data: bytes,
        see: Callable[[int, object], None],
    ) -> None:
        buffer.extend(data)
        while True:
            needed = _needed(buffer)
            if needed is None or len(buffer) < needed:
                return
            try:
                used, channel, frame = unmarshal(bytes(buffer[:needed]))
            except UnmarshalingException:
                del buffer[:needed]
                continue
            del buffer[:used]
            see(channel, frame)

    def _server_frame(self, channel: int, frame: object) -> None:
        if isinstance(frame, Basic.Deliver | Basic.GetOk):
            self._held.setdefault(channel, set()).add(frame.delivery_tag or 0)

    def _client_frame(self, channel: int, frame: object) -> None:
        if isinstance(frame, Basic.Ack):
            self._acks.acked += self._take(channel, frame.delivery_tag, frame.multiple)
        elif isinstance(frame, Basic.Nack):
            self._take(channel, frame.delivery_tag, frame.multiple)
        elif isinstance(frame, Basic.Reject):
            self._take(channel, frame.delivery_tag, multiple=False)

    def _take(self, channel: int, tag: int, multiple: bool) -> int:
        held = self._held.setdefault(channel, set())
        gone = {each for each in held if each <= tag} if multiple else {tag} & held
        held -= gone
        return len(gone)


class _Queue(QueueUnderTest):
    def __init__(
        self,
        *,
        direct: str,
        through_proxy: str,
        proxy: Proxy,
        name: str,
        exchange: str,
        acks: _Acks,
    ) -> None:
        self._direct = direct
        self._proxy = proxy
        self._acks = acks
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
        ready = await _ready(self._direct, self.name)
        left = max(0, self._published - self._acks.acked)
        return max(ready, left)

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
    acks = _Acks()
    async with proxy_to(host, port, watch=acks.wire) as proxy:
        through = _with_address(url, "127.0.0.1", proxy.port)
        queue = _Queue(
            direct=url,
            through_proxy=through,
            proxy=proxy,
            name=name,
            exchange=exchange,
            acks=acks,
        )
        try:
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


async def _ready(url: str, queue: str) -> int:
    connection = await aio_pika.connect(url)
    try:
        channel = await connection.channel()
        declared = await channel.declare_queue(queue, durable=True, passive=True)
        return int(declared.declaration_result.message_count or 0)
    finally:
        await connection.close()


def _needed(buffer: bytearray) -> int | None:
    if len(buffer) < 4:
        return None
    if bytes(buffer[:4]) == _HEADER:
        return 8
    if len(buffer) < 7:
        return None
    size = int.from_bytes(buffer[3:7], "big")
    return 7 + size + 1
