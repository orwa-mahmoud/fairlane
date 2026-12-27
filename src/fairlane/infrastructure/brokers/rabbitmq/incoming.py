"""Takes messages from a RabbitMQ queue."""

import asyncio
import json
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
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
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.rabbitmq.connection import (
    LOST_CONNECTION,
    connect,
    leave,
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
        async with self._leaving_on_trouble():
            channel, queue = await self._ready()
            arrived = await _take(channel, queue, room)
        self._held = {_delivery(self._settings.name, message): message for message in arrived}
        return list(self._held)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        async with self._leaving_on_trouble():
            for delivery in deliveries:
                if delivery in self._held:
                    await self._held.pop(delivery).ack()

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        async with self._leaving_on_trouble():
            for delivery in deliveries:
                if delivery in self._held:
                    await self._held.pop(delivery).nack(requeue=True)

    async def close(self) -> None:
        """Leave RabbitMQ, which puts everything in hand back on the queue."""
        self._held = {}
        connection, self._connection = self._connection, None
        self._channel = None
        self._queue = None
        await leave(connection)

    @asynccontextmanager
    async def _leaving_on_trouble(self) -> AsyncIterator[None]:
        """Close after an error or a stop, so that no message stays in hand unseen."""
        try:
            yield
        except LOST_CONNECTION as exc:
            await self.close()
            raise unreachable() from exc
        except (BrokerError, ConfigurationError, asyncio.CancelledError):
            await self.close()
            raise

    async def _ready(self) -> tuple[AbstractChannel, AbstractQueue]:
        if self._channel is not None and self._queue is not None and not self._channel.is_closed:
            return self._channel, self._queue
        await self.close()
        self._connection = await connect(self._settings.server)
        self._channel = await self._connection.channel()
        self._queue = await self._open_queue(self._channel)
        return self._channel, self._queue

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
    channel: AbstractChannel, queue: AbstractQueue, room: int
) -> list[AbstractIncomingMessage]:
    await channel.set_qos(prefetch_count=room)
    arrived: asyncio.Queue[AbstractIncomingMessage] = asyncio.Queue()
    tag = await queue.consume(arrived.put, no_ack=False)
    first = await _first(arrived)
    # Once the cancel is answered, RabbitMQ sends no more, and what it had sent is here.
    await queue.cancel(tag)
    taken = [] if first is None else [first]
    while not arrived.empty():
        taken.append(arrived.get_nowait())
    return taken


async def _first(
    arrived: asyncio.Queue[AbstractIncomingMessage],
) -> AbstractIncomingMessage | None:
    try:
        async with asyncio.timeout(WAIT_SECONDS):
            return await arrived.get()
    except TimeoutError:
        return None


def _delivery(queue: str, message: AbstractIncomingMessage) -> Delivery:
    return Delivery(
        body=message.body,
        # The delivery tag is another one each time the message comes, so it names nothing.
        position=f"{queue}/{message.message_id}" if message.message_id else queue,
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
