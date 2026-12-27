"""Publishes events to a RabbitMQ exchange."""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Final

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange
from aio_pika.exceptions import ChannelNotFoundEntity, ChannelPreconditionFailed, DeliveryError
from aiormq.abc import DeliveredMessage

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.rabbitmq.connection import (
    LOST_CONNECTION,
    connect,
    unreachable,
)
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitExchange

CONFIRM_SECONDS: Final = 20.0
"""Shorter than the bridge's 30 seconds, so confirmed events can still be stored."""
CLOSE_SECONDS: Final = 5.0
"""How long RabbitMQ may take to answer a close. A silent server must not hold the bridge."""
_UNROUTABLE: Final = (
    "No queue takes this event. Bind a queue to the exchange for its name, "
    "then send the event again."
)
_TOO_LARGE: Final = (
    "This event is larger than RabbitMQ accepts. Send a smaller body, or raise max_message_size "
    "on the server."
)
_NOT_IN_TIME: Final = (
    "RabbitMQ did not confirm the events in time. Check that it is not blocked by a memory or "
    "disk alarm."
)


@dataclass(slots=True)
class _Answers:
    """What RabbitMQ said about the events of one publish."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    not_taken: list[str] = field(default_factory=list)
    """RabbitMQ said no for now, so these come again."""
    channel_closed: bool = False
    """One event was too large, and RabbitMQ does not say which."""
    lost: Exception | None = None

    def begin_again(self) -> None:
        """Forget how the channel ended. What was answered stays."""
        self.channel_closed = False
        self.lost = None

    def settled(self, event: OutgoingEvent) -> bool:
        return event.id in {*self.confirmed, *self.refused, *self.not_taken}


class RabbitPublisher:
    """Sends events to one exchange and waits until RabbitMQ has answered for each."""

    def __init__(self, exchange: RabbitExchange) -> None:
        self._settings = exchange
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        answers = _Answers()
        limit = asyncio.timeout(CONFIRM_SECONDS)
        problem = unreachable()
        try:
            async with limit:
                await self._send(events, answers)
        except TimeoutError as exc:
            if not limit.expired():
                raise
            answers.lost = exc
            problem = BrokerError(_NOT_IN_TIME)
        if answers.lost is not None:
            await self.close()
            if not answers.confirmed and not answers.refused:
                raise problem from answers.lost
        return SendReport(confirmed=answers.confirmed, refused=answers.refused)

    async def close(self) -> None:
        connection = self._connection
        self._connection = None
        self._channel = None
        self._exchange = None
        # A connection that is already gone needs no close, and asking would fail.
        if connection is None or connection.is_closed:
            return
        try:
            async with asyncio.timeout(CLOSE_SECONDS):
                await connection.close()
        except (*LOST_CONNECTION, RuntimeError) as exc:
            raise unreachable() from exc

    async def _send(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        exchange = await self._ready()
        async with asyncio.TaskGroup() as group:
            for event in events:
                group.create_task(_publish(exchange, event, answers))
        if not answers.channel_closed:
            return
        answers.begin_again()
        if len(events) == 1:
            answers.refused[events[0].id] = _TOO_LARGE
            return
        for event in events:
            if not answers.settled(event):
                await self._send([event], answers)
            if answers.lost is not None:
                return

    async def _ready(self) -> AbstractExchange:
        if self._exchange is not None and self._channel is not None and not self._channel.is_closed:
            return self._exchange
        await self.close()
        try:
            self._connection = await connect(self._settings.server)
            self._channel = await self._connection.channel(publisher_confirms=True)
            self._exchange = await _opened(self._channel, self._settings)
        except LOST_CONNECTION as exc:
            raise unreachable() from exc
        return self._exchange


async def _opened(channel: AbstractChannel, settings: RabbitExchange) -> AbstractExchange:
    try:
        if settings.create:
            return await channel.declare_exchange(settings.name, "topic", durable=True)
        return await channel.get_exchange(settings.name)
    except ChannelNotFoundEntity as exc:
        raise BrokerError(
            f"The RabbitMQ exchange {settings.name} does not exist. Create it, or set create so "
            "that Fairlane makes a durable topic exchange."
        ) from exc
    except ChannelPreconditionFailed as exc:
        raise BrokerError(
            f"The RabbitMQ exchange {settings.name} exists with other settings. Use a durable "
            "topic exchange, or give it another name."
        ) from exc


async def _publish(exchange: AbstractExchange, event: OutgoingEvent, answers: _Answers) -> None:
    try:
        answer = await exchange.publish(_message(event), routing_key=event.name, mandatory=True)
    except ChannelPreconditionFailed:
        answers.channel_closed = True
    except DeliveryError:
        answers.not_taken.append(event.id)
    except LOST_CONNECTION as exc:
        answers.lost = exc
    else:
        if isinstance(answer, DeliveredMessage):
            answers.refused[event.id] = _UNROUTABLE
        else:
            answers.confirmed.append(event.id)


def _message(event: OutgoingEvent) -> Message:
    return Message(
        event.body,
        headers=dict(event.headers),
        content_type="application/json",
        delivery_mode=DeliveryMode.PERSISTENT,
        message_id=event.id,
        correlation_id=event.headers.get("correlation-id"),
        type=event.name,
    )
