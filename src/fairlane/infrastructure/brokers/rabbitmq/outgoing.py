"""Publishes events to a RabbitMQ exchange."""

import asyncio
from collections.abc import Sequence
from typing import Final

from aio_pika import DeliveryMode, Message
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractExchange
from aio_pika.exceptions import (
    ChannelNotFoundEntity,
    ChannelPreconditionFailed,
    DeliveryError,
)
from aiormq.abc import DeliveredMessage
from pamqp.commands import Basic

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.rabbitmq.connection import (
    LOST_CONNECTION,
    connect,
    lost_connection,
    unreachable,
)
from fairlane.infrastructure.brokers.rabbitmq.settings import RabbitExchange

CONFIRM_SECONDS: Final = 20.0
"""Shorter than the bridge's 30 seconds, so confirmed events can still be stored."""
CLOSE_SECONDS: Final = 5.0
"""How long RabbitMQ may take to answer a close. A silent server must not hold the bridge."""
_CLOSE_ERRORS: Final = (*LOST_CONNECTION, RuntimeError)
_UNROUTABLE: Final = (
    "No queue takes this event. Bind a queue to the exchange for its name, "
    "then send the event again."
)
_TOO_LARGE: Final = (
    "This event is larger than RabbitMQ accepts. Send a smaller body, or raise max_message_size "
    "on the server."
)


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
            return await self._send(await self._ready(), events)
        except asyncio.CancelledError:
            await asyncio.shield(self._drop())
            raise
        except BrokerError:
            await self._drop()
            raise
        except Exception as exc:
            await self._drop()
            error = _broker_error(exc, self._settings.name)
            if error is exc:
                raise
            raise error from exc

    async def close(self) -> None:
        failed = await self._leave()
        if failed is not None:
            raise unreachable() from failed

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
                if _too_large(answers):
                    return await self._send_alone(events, answers)
                return _settled(events, answers)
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

    async def _send_alone(
        self, events: Sequence[OutgoingEvent], answers: Sequence[object]
    ) -> SendReport:
        kept = _report(events, answers)
        confirmed = list(kept.confirmed)
        refused = dict(kept.refused)
        pending = [
            event
            for event in events
            if event.id not in kept.confirmed and event.id not in kept.refused
        ]
        await self._drop()
        if len(events) == 1:
            refused[events[0].id] = _TOO_LARGE
            return SendReport(confirmed=confirmed, refused=refused)
        for event in pending:
            answer = await self._publish_one(event)
            if answer is None:
                break
            if isinstance(answer, ChannelPreconditionFailed):
                refused[event.id] = _TOO_LARGE
                continue
            if isinstance(answer, DeliveryError):
                continue
            one = _settled([event], [answer])
            confirmed.extend(one.confirmed)
            refused.update(one.refused)
        return SendReport(confirmed=confirmed, refused=refused)

    async def _publish_one(self, event: OutgoingEvent) -> object | None:
        try:
            return await _publish(await self._ready(), event)
        except ChannelPreconditionFailed as exc:
            await self._drop()
            return exc
        except DeliveryError as exc:
            return exc
        except Exception as exc:
            if lost_connection(exc):
                await self._drop()
                return None
            raise

    async def _drop(self) -> None:
        await self._leave()

    async def _leave(self) -> BaseException | None:
        connection = self._connection
        self._connection = None
        self._channel = None
        self._exchange = None
        if connection is None or connection.is_closed:
            return None
        try:
            async with asyncio.timeout(CLOSE_SECONDS):
                await connection.close()
        except _CLOSE_ERRORS as exc:
            return exc
        return None


async def _exchange(channel: AbstractChannel, settings: RabbitExchange) -> AbstractExchange:
    if settings.create:
        return await channel.declare_exchange(settings.name, "topic", durable=True)
    return await channel.get_exchange(settings.name)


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


def _too_large(answers: Sequence[object]) -> bool:
    return any(isinstance(answer, ChannelPreconditionFailed) for answer in answers)


def _settled(events: Sequence[OutgoingEvent], answers: Sequence[object]) -> SendReport:
    lost: BaseException | None = None
    for answer in answers:
        if _answered(answer) or isinstance(answer, DeliveryError):
            continue
        if isinstance(answer, BaseException) and not lost_connection(answer):
            raise answer
        if isinstance(answer, BaseException):
            lost = answer
    report = _report(events, answers)
    if lost is not None and not report.confirmed and not report.refused:
        raise unreachable() from lost
    return report


def _report(events: Sequence[OutgoingEvent], answers: Sequence[object]) -> SendReport:
    confirmed: list[str] = []
    refused: dict[str, str] = {}
    for event, answer in zip(events, answers, strict=True):
        if isinstance(answer, Basic.Ack):
            confirmed.append(event.id)
        elif isinstance(answer, DeliveredMessage):
            refused[event.id] = _UNROUTABLE
    return SendReport(confirmed=confirmed, refused=refused)


def _answered(answer: object) -> bool:
    return isinstance(answer, (Basic.Ack, DeliveredMessage))


def _broker_error(cause: Exception, exchange: str) -> Exception:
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
    if lost_connection(cause):
        return unreachable()
    return cause
