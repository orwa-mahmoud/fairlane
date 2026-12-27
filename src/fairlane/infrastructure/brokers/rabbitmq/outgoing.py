"""Publishes events to a RabbitMQ exchange."""

import asyncio
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Final

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange
from aio_pika.exceptions import ChannelNotFoundEntity, ChannelPreconditionFailed, DeliveryError
from aiormq.abc import DeliveredMessage
from pamqp.commands import Basic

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


@dataclass(slots=True)
class _Answers:
    """What RabbitMQ said about the events of one publish."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    nacked: list[str] = field(default_factory=list)
    stopped: list[OutgoingEvent] = field(default_factory=list)
    lost: Exception | None = None


class RabbitPublisher:
    """Sends events to one exchange and waits until RabbitMQ has answered for each."""

    def __init__(self, exchange: RabbitExchange) -> None:
        self._settings = exchange
        self._connection: AbstractConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        if not events:
            return SendReport()
        try:
            return await self._send(events)
        except asyncio.CancelledError:
            with suppress(BrokerError):
                await asyncio.shield(self.close())
            raise
        except Exception:
            with suppress(BrokerError):
                await self.close()
            raise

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

    async def _send(self, events: Sequence[OutgoingEvent]) -> SendReport:
        answers = _Answers()
        try:
            async with asyncio.timeout(CONFIRM_SECONDS):
                await self._round(events, answers)
                if answers.stopped:
                    await self._alone(events, answers)
        except TimeoutError as exc:
            if len(events) == 1 and answers.stopped:
                answers.refused[events[0].id] = _TOO_LARGE
            elif not (answers.confirmed or answers.refused or answers.nacked or answers.stopped):
                raise BrokerError(
                    "RabbitMQ did not confirm the events in time. Check that it is not "
                    "blocked by a memory or disk alarm."
                ) from exc
        if not answers.confirmed and not answers.refused and answers.lost is not None:
            raise unreachable() from answers.lost
        return SendReport(confirmed=answers.confirmed, refused=answers.refused)

    async def _alone(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        if len(events) == 1:
            answers.refused[events[0].id] = _TOO_LARGE
            return
        # The channel is closed, so every event without an answer is sent again on its own.
        for event in events:
            if event.id in _done(answers):
                continue
            answers.stopped.clear()
            await self._round((event,), answers)
            if answers.stopped:
                answers.refused[event.id] = _TOO_LARGE
            elif answers.lost is not None and event.id not in _done(answers):
                return

    async def _round(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        exchange = await self._ready()
        try:
            async with asyncio.TaskGroup() as group:
                for event in events:
                    group.create_task(_publish(exchange, event, answers))
        except ExceptionGroup as errors:
            raise _one_error(errors) from errors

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
        answers.stopped.append(event)
    except DeliveryError:
        answers.nacked.append(event.id)
    except LOST_CONNECTION as exc:
        answers.lost = exc
    else:
        if isinstance(answer, DeliveredMessage):
            answers.refused[event.id] = _UNROUTABLE
        elif isinstance(answer, Basic.Ack):
            answers.confirmed.append(event.id)
        else:
            raise TypeError("RabbitMQ answered a publish without a confirm or a return.")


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


def _done(answers: _Answers) -> set[str]:
    return {*answers.confirmed, *answers.refused, *answers.nacked}


def _one_error(errors: ExceptionGroup) -> BaseException:
    if len(errors.exceptions) != 1:
        return errors
    only = errors.exceptions[0]
    return _one_error(only) if isinstance(only, ExceptionGroup) else only
