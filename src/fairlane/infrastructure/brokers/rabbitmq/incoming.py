"""Takes messages from a RabbitMQ queue."""

import asyncio
import json
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from typing import Any, Final

from aio_pika.abc import (
    AbstractChannel,
    AbstractConnection,
    AbstractIncomingMessage,
    AbstractQueue,
)
from aio_pika.exceptions import ChannelNotFoundEntity
from aiormq.exceptions import ChannelAccessRefused

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.rabbitmq.connection import (
    LOST_CONNECTION,
    connect,
    unreachable,
)
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitQueue

WAIT_SECONDS: Final = 0.5
"""How long ``receive`` waits for a message before it returns nothing."""
QUEUE_ARGUMENTS: Final[dict[str, Any]] = {"x-queue-type": "classic"}
"""A classic queue keeps a message however often it is given back. A quorum queue drops or
dead-letters it after 20 failed deliveries, and a lost connection counts as one, so a database
outage could throw work away."""


class RabbitMessages:
    """The messages of one durable queue."""

    def __init__(self, queue: RabbitQueue) -> None:
        self._settings = queue
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._queue: AbstractQueue | None = None
        self._held: dict[Delivery, AbstractIncomingMessage] = {}

    async def receive(self, room: int) -> Sequence[Delivery]:
        if room < 1:
            return ()
        try:
            channel, queue = await self._ready()
            return await self._take(channel, queue, room)
        except asyncio.CancelledError:
            await asyncio.shield(self._drop())
            raise
        except BrokerError:
            await self._drop()
            raise
        except LOST_CONNECTION as exc:
            await self._drop()
            raise unreachable() from exc

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        await self._settle(deliveries, acknowledge=True)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        await self._settle(deliveries, acknowledge=False)

    async def close(self) -> None:
        await self._drop()

    async def _ready(self) -> tuple[AbstractChannel, AbstractQueue]:
        if (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and self._queue is not None
            and not self._channel.is_closed
        ):
            return self._channel, self._queue
        await self._drop()
        self._connection = await connect(self._settings.server)
        try:
            channel = await self._connection.channel()
            queue = await self._open_queue(channel)
        except BaseException:
            await self._drop()
            raise
        self._channel = channel
        self._queue = queue
        return channel, queue

    async def _open_queue(self, channel: AbstractChannel) -> AbstractQueue:
        name = self._settings.name
        binding = self._settings.create
        try:
            if binding is None:
                queue = await channel.declare_queue(name, durable=True, passive=True)
            else:
                exchange = await channel.declare_exchange(binding.exchange, "topic", durable=True)
                queue = await channel.declare_queue(name, durable=True, arguments=QUEUE_ARGUMENTS)
                for routing_key in binding.routing_keys:
                    await queue.bind(exchange, routing_key)
        except ChannelNotFoundEntity as exc:
            raise BrokerError(
                f"The RabbitMQ queue {name!r} does not exist. Create it, or give "
                "RabbitQueue.create so that Fairlane can make it."
            ) from exc
        except ChannelAccessRefused as exc:
            raise BrokerError(
                f"This user may not use the RabbitMQ queue {name!r}. Allow read on it, and "
                "configure when Fairlane should create it."
            ) from exc
        else:
            return queue

    async def _take(
        self, channel: AbstractChannel, queue: AbstractQueue, room: int
    ) -> Sequence[Delivery]:
        await channel.set_qos(prefetch_count=room)
        arrived: asyncio.Queue[AbstractIncomingMessage] = asyncio.Queue()
        tag = await queue.consume(arrived.put, no_ack=False)
        taken: list[AbstractIncomingMessage] = []
        first = await _first(arrived)
        if first is not None:
            taken.append(first)
            _drain(arrived, taken)
        await queue.cancel(tag)
        _drain(arrived, taken)
        deliveries = [_delivery(self._settings.name, message) for message in taken]
        self._held.update(zip(deliveries, taken, strict=True))
        return deliveries

    async def _settle(self, deliveries: Sequence[Delivery], *, acknowledge: bool) -> None:
        held = [
            (delivery, self._held[delivery]) for delivery in deliveries if delivery in self._held
        ]
        if not held:
            return
        try:
            if self._channel is None or self._channel.is_closed:
                raise unreachable()
            for _delivery, message in held:
                if acknowledge:
                    await message.ack()
                else:
                    await message.nack(requeue=True)
        except BrokerError:
            await self._drop()
            raise
        except LOST_CONNECTION as exc:
            await self._drop()
            raise unreachable() from exc
        for delivery, _message in held:
            self._held.pop(delivery, None)

    async def _drop(self) -> None:
        self._held.clear()
        connection = self._connection
        self._connection = None
        self._channel = None
        self._queue = None
        if connection is None:
            return
        try:
            await connection.close()
        except LOST_CONNECTION:
            return


async def _first(
    arrived: asyncio.Queue[AbstractIncomingMessage],
) -> AbstractIncomingMessage | None:
    try:
        async with asyncio.timeout(WAIT_SECONDS):
            return await arrived.get()
    except TimeoutError:
        return None


def _delivery(queue: str, message: AbstractIncomingMessage) -> Delivery:
    identity = message.message_id or str(message.delivery_tag)
    return Delivery(
        body=message.body,
        position=f"{queue}/{identity}",
        headers=_headers(message.headers),
        order=queue,
    )


def _headers(raw: Mapping[str, object] | None) -> dict[str, str]:
    if not raw:
        return {}
    return {str(name): _text(value) for name, value in raw.items()}


def _text(value: object) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, dict | list | tuple):
        return json.dumps(value, default=str, separators=(",", ":"))
    return str(value)


def _drain(
    arrived: asyncio.Queue[AbstractIncomingMessage], taken: list[AbstractIncomingMessage]
) -> None:
    while True:
        try:
            taken.append(arrived.get_nowait())
        except asyncio.QueueEmpty:
            return
