"""Takes messages from a RabbitMQ queue."""

import asyncio
import json
from collections.abc import Iterable, Mapping, Sequence
from datetime import date, datetime
from typing import Any, Final

from aio_pika.abc import (
    AbstractChannel,
    AbstractConnection,
    AbstractIncomingMessage,
    AbstractQueue,
)
from aio_pika.exceptions import AMQPError, ChannelNotFoundEntity

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError, ConfigurationError
from fairlane.infrastructure.brokers.rabbitmq.connection import connect
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitQueue

WAIT_SECONDS: Final = 0.5
"""How long ``receive`` waits for a message before it returns nothing."""
NOT_FOUND: Final = 404
"""The AMQP reply when a queue or exchange is missing."""
QUEUE_ARGUMENTS: Final[dict[str, Any]] = {"x-queue-type": "classic"}
"""A classic queue keeps a message however often it is given back. A quorum queue drops or
dead-letters it after 20 failed deliveries, and a lost connection counts as one, so a database
outage could throw work away."""
_FAILURES: Final = (AMQPError, OSError, TimeoutError, asyncio.IncompleteReadError)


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
            await self._ready()
            return await self._take(room)
        except asyncio.CancelledError:
            await self._let_go()
            raise
        except (BrokerError, ConfigurationError):
            await self._drop()
            raise
        except _FAILURES as exc:
            await self._drop()
            raise _unavailable() from exc

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        await self._settle(deliveries, acknowledge=True)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        await self._settle(deliveries, acknowledge=False)

    async def close(self) -> None:
        await self._let_go()
        await self._drop()

    async def _ready(self) -> None:
        if self._channel is not None and not self._channel.is_closed:
            return
        await self._drop()
        connection = await connect(self._settings.server)
        try:
            channel = await connection.channel()
            queue = await self._open_queue(channel)
        except BaseException:
            self._connection = connection
            await self._drop()
            raise
        self._connection = connection
        self._channel = channel
        self._queue = queue

    async def _open_queue(self, channel: AbstractChannel) -> AbstractQueue:
        name = self._settings.name
        binding = self._settings.create
        if binding is None:
            try:
                return await channel.declare_queue(name, durable=True, passive=True)
            except AMQPError as exc:
                if not _missing(exc):
                    raise
                raise ConfigurationError(
                    f"The RabbitMQ queue {name!r} does not exist. Create it, or give "
                    "RabbitQueue.create so that Fairlane can make it."
                ) from exc
        exchange = await channel.declare_exchange(binding.exchange, "topic", durable=True)
        queue = await channel.declare_queue(name, durable=True, arguments=QUEUE_ARGUMENTS)
        for routing_key in binding.routing_keys:
            await queue.bind(exchange, routing_key)
        return queue

    async def _take(self, room: int) -> Sequence[Delivery]:
        channel = self._channel
        queue = self._queue
        if channel is None or queue is None:
            raise _unavailable()
        await channel.set_qos(prefetch_count=room)
        arrived: asyncio.Queue[AbstractIncomingMessage] = asyncio.Queue()
        tag = await queue.consume(arrived.put, no_ack=False)
        taken: list[AbstractIncomingMessage] = []
        try:
            first = await self._first(arrived, channel, taken)
            if first is not None:
                taken.append(first)
                _drain(arrived, taken)
            await self._cancel(queue, tag)
            _drain(arrived, taken)
            kept, extra = taken[:room], taken[room:]
            for message in extra:
                await message.nack(requeue=True)
            deliveries = [_delivery(self._settings.name, message) for message in kept]
            self._held.update(zip(deliveries, kept, strict=True))
        except BaseException:
            _drain(arrived, taken)
            await self._nack_taken(taken)
            raise
        return deliveries

    async def _first(
        self,
        arrived: asyncio.Queue[AbstractIncomingMessage],
        channel: AbstractChannel,
        taken: list[AbstractIncomingMessage],
    ) -> AbstractIncomingMessage | None:
        getter = asyncio.create_task(arrived.get())
        closed = asyncio.create_task(_channel_closed(channel))
        try:
            done, _pending = await asyncio.wait(
                (getter, closed), timeout=WAIT_SECONDS, return_when=asyncio.FIRST_COMPLETED
            )
        except BaseException:
            if getter.done() and not getter.cancelled() and getter.exception() is None:
                taken.append(getter.result())
            raise
        finally:
            getter.cancel()
            closed.cancel()
            await asyncio.gather(getter, closed, return_exceptions=True)
        if getter in done:
            return getter.result()
        if closed in done:
            raise _unavailable()
        return None

    async def _cancel(self, queue: AbstractQueue, tag: str) -> None:
        try:
            await queue.cancel(tag)
        except _FAILURES:
            if self._channel is None or self._channel.is_closed:
                return
            raise

    async def _settle(self, deliveries: Sequence[Delivery], *, acknowledge: bool) -> None:
        held = [
            (delivery, self._held[delivery]) for delivery in deliveries if delivery in self._held
        ]
        if not held:
            return
        messages = [message for _delivery, message in held]
        try:
            if self._channel is None or self._channel.is_closed:
                raise _unavailable()
            if acknowledge:
                await self._acknowledge(messages)
            else:
                await self._return_messages(messages)
            await self._channel.set_qos(prefetch_count=1)
        except BrokerError:
            await self._drop()
            raise
        except _FAILURES as exc:
            await self._drop()
            raise _unavailable() from exc
        for delivery, _message in held:
            self._held.pop(delivery, None)

    async def _acknowledge(self, messages: Sequence[AbstractIncomingMessage]) -> None:
        ordered = _by_tag(messages)
        if _oldest(ordered, self._held.values()):
            await ordered[-1].ack(multiple=True)
            return
        for message in ordered:
            await message.ack()

    async def _return_messages(self, messages: Sequence[AbstractIncomingMessage]) -> None:
        if not messages:
            return
        ordered = _by_tag(messages)
        if _oldest(ordered, self._held.values() or ordered):
            await ordered[-1].nack(multiple=True, requeue=True)
            return
        for message in ordered:
            await message.nack(requeue=True)

    async def _nack_taken(self, taken: Sequence[AbstractIncomingMessage]) -> None:
        for message in taken:
            if message.processed:
                continue
            try:
                await message.nack(requeue=True)
            except _FAILURES:
                return

    async def _let_go(self) -> None:
        held = list(self._held.values())
        self._held.clear()
        try:
            await self._return_messages(held)
        except _FAILURES:
            await self._drop()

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
        except _FAILURES:
            return


async def _channel_closed(channel: AbstractChannel) -> None:
    await channel.closed()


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


def _by_tag(
    messages: Sequence[AbstractIncomingMessage],
) -> list[AbstractIncomingMessage]:
    return sorted(messages, key=lambda message: message.delivery_tag or 0)


def _oldest(
    chosen: Sequence[AbstractIncomingMessage], held: Iterable[AbstractIncomingMessage]
) -> bool:
    """Tell whether these messages are the oldest still unacknowledged on the channel."""
    tags = [message.delivery_tag or 0 for message in _by_tag(list(held))]
    chosen_tags = [message.delivery_tag or 0 for message in chosen]
    return bool(chosen_tags) and chosen_tags == tags[: len(chosen_tags)]


def _missing(error: BaseException) -> bool:
    missing = getattr(error, "reply_code", None) == NOT_FOUND
    return isinstance(error, ChannelNotFoundEntity) or missing


def _unavailable() -> BrokerError:
    return BrokerError(
        "RabbitMQ cannot be reached or closed the channel. Check that it runs, that the queue "
        "still exists, and that this user may read it."
    )
