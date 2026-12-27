"""Publishes events to one Kafka topic."""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Final

from aiokafka import AIOKafkaProducer
from aiokafka.errors import (
    KafkaError,
    MessageSizeTooLargeError,
    PolicyViolationError,
    RecordListTooLargeError,
    RecordTooLargeError,
)

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.connection import client_options, kafka_error
from fairlane.infrastructure.brokers.kafka.settings import KafkaTopic

PUBLISH_SECONDS: Final = 25.0
"""Shorter than the bridge wait of 30 seconds, so confirmed events can still be stored."""
CLOSE_SECONDS: Final = 5.0
"""How long a producer may take to leave when the cluster does not answer."""
MAX_BATCH_BYTES: Final = 64 * 1024
"""The most one partition buffers. A larger event still goes, alone in its batch."""
MAX_REQUEST_BYTES: Final = 100 * 1024 * 1024
"""Kafka's default ``socket.request.max.bytes``. A larger request never reaches the broker, so
below this the topic's ``max.message.bytes`` decides."""
_REFUSED: Final = (
    MessageSizeTooLargeError,
    RecordTooLargeError,
    RecordListTooLargeError,
    PolicyViolationError,
)
_TOO_LARGE: Final = (MessageSizeTooLargeError, RecordTooLargeError, RecordListTooLargeError)


@dataclass(slots=True)
class _Answers:
    """What Kafka said about the events of one call."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    lost: Exception | None = None


class KafkaPublisher:
    """Sends events to one topic. The key is the ordering key of the event."""

    def __init__(self, topic: KafkaTopic) -> None:
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        if not events:
            return SendReport()
        answers = _Answers()
        retry: list[OutgoingEvent] = []
        timed_out: TimeoutError | None = None
        limit = asyncio.timeout(PUBLISH_SECONDS)
        try:
            async with limit:
                await self._send(events, answers, retry if len(events) > 1 else None)
                if retry and answers.lost is None:
                    await self._alone(retry, answers)
        except TimeoutError as exc:
            # aiokafka can raise TimeoutError too; only this call's limit is ours to keep.
            if not limit.expired():
                raise
            timed_out = exc
        except BaseException:
            await self._drop()
            raise
        return await self._report(events, answers, timed_out)

    async def close(self) -> None:
        await self._drop()

    async def _send(
        self,
        events: Sequence[OutgoingEvent],
        answers: _Answers,
        retry: list[OutgoingEvent] | None,
    ) -> None:
        producer = await self._ready()
        waiting: list[tuple[OutgoingEvent, asyncio.Future[object]]] = []
        try:
            for event in events:
                try:
                    future: asyncio.Future[object] = await producer.send(
                        self._topic.name,
                        value=event.body,
                        key=event.order.encode(),
                        headers=[(name, value.encode()) for name, value in event.headers.items()],
                    )
                except _REFUSED as exc:
                    _refuse(event, exc, answers, retry)
                except (KafkaError, OSError) as exc:
                    answers.lost = exc
                    break
                else:
                    waiting.append((event, future))
            if waiting:
                await asyncio.wait([future for _, future in waiting])
        finally:
            _collect(waiting, answers, retry)

    async def _alone(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        """Send each refused event alone. Kafka fails a whole batch when one record is too large."""
        for event in events:
            one = _Answers()
            await self._send([event], one, None)
            answers.confirmed.extend(one.confirmed)
            answers.refused.update(one.refused)
            if one.lost is not None:
                answers.lost = one.lost
                return

    async def _report(
        self,
        events: Sequence[OutgoingEvent],
        answers: _Answers,
        timed_out: TimeoutError | None,
    ) -> SendReport:
        answered = {*answers.confirmed, *answers.refused}
        unfinished = any(event.id not in answered for event in events)
        if unfinished or answers.lost is not None or timed_out is not None:
            await self._drop()
        if answers.confirmed or answers.refused:
            return SendReport(confirmed=answers.confirmed, refused=answers.refused)
        if answers.lost is not None:
            raise kafka_error(self._topic.name, answers.lost) from answers.lost
        raise BrokerError(
            f"Kafka did not confirm events on topic {self._topic.name!r} in time. "
            "Check that the cluster runs and that the topic has in-sync replicas."
        ) from timed_out

    async def _ready(self) -> AIOKafkaProducer:
        if self._producer is not None:
            return self._producer
        producer = AIOKafkaProducer(
            **client_options(self._topic.cluster),
            acks="all",
            enable_idempotence=True,
            linger_ms=0,
            max_batch_size=MAX_BATCH_BYTES,
            max_request_size=MAX_REQUEST_BYTES,
        )
        try:
            await producer.start()
        except (KafkaError, OSError) as exc:
            await _stop(producer)
            raise kafka_error(self._topic.name, exc) from exc
        except BaseException:
            await _stop(producer)
            raise
        self._producer = producer
        return producer

    async def _drop(self) -> None:
        producer = self._producer
        self._producer = None
        if producer is not None:
            await _stop(producer)


def _refuse(
    event: OutgoingEvent,
    error: BaseException,
    answers: _Answers,
    retry: list[OutgoingEvent] | None,
) -> None:
    if retry is not None:
        retry.append(event)
        return
    answers.refused[event.id] = _refusal(error)


def _collect(
    waiting: Sequence[tuple[OutgoingEvent, asyncio.Future[object]]],
    answers: _Answers,
    retry: list[OutgoingEvent] | None,
) -> None:
    for event, future in waiting:
        if not future.done() or future.cancelled():
            continue
        error = future.exception()
        if error is None:
            answers.confirmed.append(event.id)
        elif isinstance(error, _REFUSED):
            _refuse(event, error, answers, retry)
        elif isinstance(error, Exception):
            answers.lost = answers.lost or error
        else:
            raise error


def _refusal(error: BaseException) -> str:
    if isinstance(error, _TOO_LARGE):
        return (
            "Kafka refused the event because it is larger than the topic allows. "
            "Send a smaller event, or raise the topic's max.message.bytes."
        )
    return "Kafka refused the event because the topic does not accept it as it is."


async def _stop(producer: AIOKafkaProducer) -> None:
    try:
        async with asyncio.timeout(CLOSE_SECONDS):
            await producer.stop()
    except TimeoutError:
        # stop() marks the producer closed before the sockets leave, so a later stop returns
        # at once. Close the client here when the cluster did not answer in time.
        await producer.client.close()
    except asyncio.CancelledError:
        await producer.client.close()
        raise
