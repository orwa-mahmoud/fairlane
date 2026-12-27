"""Publishes events to a RabbitMQ exchange."""

import asyncio
from collections.abc import Sequence
from typing import Final

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange
from aio_pika.exceptions import AMQPError, ChannelNotFoundEntity, ChannelPreconditionFailed
from aiormq.abc import DeliveredMessage
from pamqp.commands import Basic

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.rabbitmq.connection import connect
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitExchange

CONFIRM_SECONDS: Final = 30.0
"""How long RabbitMQ may take to confirm a batch. A blocked broker sends no error of its own."""
_FAILURES: Final = (AMQPError, OSError, TimeoutError, asyncio.IncompleteReadError)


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
            exchange = await self._ready()
            return await self._send(exchange, events)
        except asyncio.CancelledError:
            await asyncio.shield(self._drop())
            raise
        except BrokerError:
            await self._drop()
            raise
        except _FAILURES as exc:
            await self._drop()
            raise _unavailable(exc, self._settings.name) from exc

    async def close(self) -> None:
        await self._drop()

    async def _ready(self) -> AbstractExchange:
        if self._exchange is not None and self._channel is not None and not self._channel.is_closed:
            return self._exchange
        await self._drop()
        self._connection = await connect(self._settings.server)
        self._channel = await self._connection.channel(publisher_confirms=True)
        self._exchange = await _exchange(self._channel, self._settings)
        return self._exchange

    async def _send(
        self, exchange: AbstractExchange, events: Sequence[OutgoingEvent]
    ) -> SendReport:
        sending = [asyncio.create_task(_publish(exchange, event)) for event in events]
        try:
            async with asyncio.timeout(CONFIRM_SECONDS):
                answers = await asyncio.gather(*sending, return_exceptions=True)
        except TimeoutError:
            answers = await _stopped(sending)
            report = _report(events, answers)
            if report.confirmed or report.refused:
                return report
            raise BrokerError(
                "RabbitMQ did not confirm the events in time. Check that it is not blocked "
                "by a memory or disk alarm."
            ) from None
        except asyncio.CancelledError:
            await _stopped(sending)
            raise
        return _settled(events, answers, self._settings.name)

    async def _drop(self) -> None:
        connection = self._connection
        self._connection = None
        self._channel = None
        self._exchange = None
        if connection is not None and not connection.is_closed:
            await connection.close()


async def _exchange(channel: AbstractChannel, settings: RabbitExchange) -> AbstractExchange:
    if settings.create:
        return await channel.declare_exchange(settings.name, "topic", durable=True)
    return await channel.get_exchange(settings.name, ensure=False)


async def _publish(exchange: AbstractExchange, event: OutgoingEvent) -> object:
    return await exchange.publish(_message(event), routing_key=event.name, mandatory=True)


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


async def _stopped(sending: Sequence[asyncio.Task[object]]) -> list[object]:
    for task in sending:
        task.cancel()
    return list(await asyncio.gather(*sending, return_exceptions=True))


def _settled(
    events: Sequence[OutgoingEvent], answers: Sequence[object], exchange: str
) -> SendReport:
    missing = next(
        (answer for answer in answers if isinstance(answer, ChannelNotFoundEntity)), None
    )
    if missing is not None:
        raise _unavailable(missing, exchange)
    lost = next((answer for answer in answers if isinstance(answer, BaseException)), None)
    if lost is not None and not any(_answered(answer) for answer in answers):
        raise _unavailable(lost, exchange) from lost
    return _report(events, answers)


def _report(events: Sequence[OutgoingEvent], answers: Sequence[object]) -> SendReport:
    confirmed: list[str] = []
    refused: dict[str, str] = {}
    for event, answer in zip(events, answers, strict=True):
        if isinstance(answer, Basic.Ack):
            confirmed.append(event.id)
        elif isinstance(answer, DeliveredMessage):
            refused[event.id] = (
                "No queue takes this event. Bind a queue to the exchange for its name, "
                "then send the event again."
            )
    return SendReport(confirmed=confirmed, refused=refused)


def _answered(answer: object) -> bool:
    return isinstance(answer, (Basic.Ack, DeliveredMessage))


def _unavailable(cause: BaseException, exchange: str) -> BrokerError:
    if isinstance(cause, ChannelNotFoundEntity):
        return BrokerError(
            f"The RabbitMQ exchange {exchange} does not exist. Create it, or set create so "
            "that Fairlane makes a durable topic exchange."
        )
    if isinstance(cause, ChannelPreconditionFailed):
        return BrokerError(
            f"The RabbitMQ exchange {exchange} exists with other settings. Use a durable "
            "topic exchange, or give it another name."
        )
    if isinstance(cause, BrokerError):
        return cause
    return BrokerError(
        "RabbitMQ cannot be reached. Check that it runs, and the host, the user and the "
        "vhost in the URL."
    )
