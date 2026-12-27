"""Publishes events to one Kafka topic."""

import asyncio
from collections.abc import Sequence
from typing import Final

from aiokafka import AIOKafkaProducer
from aiokafka.errors import (
    InvalidTopicError,
    KafkaError,
    MessageSizeTooLargeError,
    OutOfOrderSequenceNumber,
    PolicyViolationError,
    ProducerClosed,
    ProducerFenced,
    RecordListTooLargeError,
    RecordTooLargeError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)

from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.connection import client_options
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
_SPENT: Final = (
    ProducerFenced,
    OutOfOrderSequenceNumber,
    ProducerClosed,
)
_MISSING: Final = (
    UnknownTopicOrPartitionError,
    InvalidTopicError,
    TopicAuthorizationFailedError,
)
_OPEN: Final = object()


class KafkaPublisher:
    """Sends events to one topic. The key is the ordering key of the event."""

    def __init__(self, topic: KafkaTopic) -> None:
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        if not events:
            return SendReport()
        try:
            return await self._publish(events)
        except BaseException:
            await self._drop()
            raise

    async def close(self) -> None:
        await self._drop()

    async def _publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        waiting: list[tuple[OutgoingEvent, asyncio.Future[object]]] = []
        refused: dict[str, str] = {}
        delayed: BaseException | None = None
        try:
            async with asyncio.timeout(PUBLISH_SECONDS):
                delayed = await self._enqueue(events, waiting, refused)
                futures = [future for _, future in waiting]
                if futures:
                    await asyncio.wait(futures)
        except TimeoutError:
            pass
        report = await self._answers(waiting, refused, delayed)
        if len(events) == 1 or not report.refused:
            return report
        return await self._alone(events, report)

    async def _enqueue(
        self,
        events: Sequence[OutgoingEvent],
        waiting: list[tuple[OutgoingEvent, asyncio.Future[object]]],
        refused: dict[str, str],
    ) -> BaseException | None:
        producer = await self._ready()
        for event in events:
            try:
                future: asyncio.Future[object] = await producer.send(
                    self._topic.name,
                    value=event.body,
                    key=event.order.encode(),
                    headers=_headers(event),
                )
                waiting.append((event, future))
            except _REFUSED as exc:
                refused[event.id] = _refusal(exc)
            except _MISSING as exc:
                await self._drop()
                raise _unavailable(self._topic.name, exc) from exc
            except (KafkaError, OSError) as exc:
                return exc
        return None

    async def _answers(
        self,
        waiting: Sequence[tuple[OutgoingEvent, asyncio.Future[object]]],
        refused: dict[str, str],
        delayed: BaseException | None,
    ) -> SendReport:
        confirmed: list[str] = []
        open_left = False
        for event, future in waiting:
            answer = _answer(future)
            if answer is _OPEN:
                open_left = True
            elif isinstance(answer, _REFUSED):
                refused[event.id] = _refusal(answer)
            elif isinstance(answer, (KafkaError, OSError)):
                delayed = delayed or answer
            elif isinstance(answer, BaseException):
                raise answer
            else:
                confirmed.append(event.id)
        if open_left or delayed is not None:
            await self._drop()
        if confirmed or refused:
            return SendReport(confirmed=confirmed, refused=refused)
        if delayed is not None:
            raise _unavailable(self._topic.name, delayed) from delayed
        raise BrokerError(
            f"Kafka did not confirm events on topic {self._topic.name!r} in time. "
            "Check that the cluster runs and that the topic has in-sync replicas."
        )

    async def _alone(self, events: Sequence[OutgoingEvent], report: SendReport) -> SendReport:
        """Send each refused event alone. Kafka fails a whole batch when one record is too large."""
        confirmed = list(report.confirmed)
        refused: dict[str, str] = {}
        for event in events:
            if event.id not in report.refused:
                continue
            one = await self._publish([event])
            confirmed.extend(one.confirmed)
            refused.update(one.refused)
        return SendReport(confirmed=confirmed, refused=refused)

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
            raise _unavailable(self._topic.name, exc) from exc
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


def _headers(event: OutgoingEvent) -> list[tuple[str, bytes]]:
    return [(name, value.encode()) for name, value in event.headers.items()]


def _answer(future: asyncio.Future[object]) -> object:
    if not future.done():
        return _OPEN
    if future.cancelled():
        raise asyncio.CancelledError
    error = future.exception()
    return future.result() if error is None else error


def _refusal(error: BaseException) -> str:
    too_large = (MessageSizeTooLargeError, RecordTooLargeError, RecordListTooLargeError)
    if isinstance(error, too_large):
        return (
            "Kafka refused the event because it is larger than the topic allows. "
            "Send a smaller event, or raise the topic's max.message.bytes."
        )
    return "Kafka refused the event because the topic does not accept it as it is."


def _unavailable(topic: str, error: BaseException) -> BrokerError:
    if isinstance(error, TopicAuthorizationFailedError):
        text = (
            f"Kafka refused access to topic {topic!r}. "
            "Check that this user may write to that topic."
        )
    elif isinstance(error, _MISSING):
        text = (
            f"Kafka has no topic {topic!r} that this producer can use. "
            "Create it, or check the name."
        )
    elif isinstance(error, _SPENT):
        text = f"Kafka ended the producer for topic {topic!r}. The next send opens another one."
    else:
        text = (
            f"Kafka cannot take events for topic {topic!r}. "
            "Check that the cluster runs, its address and how to sign in."
        )
    return BrokerError(text)


async def _stop(producer: AIOKafkaProducer) -> None:
    stopping = asyncio.create_task(producer.stop())
    cancelled = False
    try:
        await asyncio.wait({stopping}, timeout=CLOSE_SECONDS)
    except asyncio.CancelledError:
        cancelled = True
    if stopping.done() and not stopping.cancelled() and stopping.exception() is None:
        if cancelled:
            raise asyncio.CancelledError
        return
    stopping.cancel()
    await producer.client.close()
    await asyncio.wait((stopping,))
    if cancelled:
        raise asyncio.CancelledError
