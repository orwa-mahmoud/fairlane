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
"""Shorter than the bridge wait of 30 seconds, so this adapter reports the timeout itself."""
CLOSE_SECONDS: Final = 5.0
"""How long a producer may take to leave when the cluster does not answer."""
MAX_BATCH_BYTES: Final = 64 * 1024
"""The most one partition buffers. A larger event still goes, alone in its batch."""
MAX_REQUEST_BYTES: Final = 1024 * 1024
"""Kafka's default request cap, and the largest event this producer will send."""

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


class KafkaPublisher:
    """Sends events to one topic. The key is the ordering key of the event."""

    def __init__(self, topic: KafkaTopic) -> None:
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        if not events:
            return SendReport()
        try:
            async with asyncio.timeout(PUBLISH_SECONDS):
                return await self._send(events)
        except TimeoutError as exc:
            await self._drop()
            raise BrokerError(
                f"Kafka did not confirm events on topic {self._topic.name!r} in time. "
                "Check that the cluster runs and that the topic has in-sync replicas."
            ) from exc
        except asyncio.CancelledError:
            await self._drop()
            raise

    async def close(self) -> None:
        await self._drop()

    async def _send(self, events: Sequence[OutgoingEvent]) -> SendReport:
        producer = await self._ready()
        waiting: list[tuple[OutgoingEvent, asyncio.Future[object]]] = []
        refused: dict[str, str] = {}
        try:
            for event in events:
                try:
                    waiting.append((event, await self._enqueue(producer, event)))
                except _REFUSED as exc:
                    refused[event.id] = _refusal(exc)
            await producer.flush()
        except _MISSING as exc:
            await self._drop()
            raise _unavailable(self._topic.name, exc) from exc
        except (*_SPENT, KafkaError, OSError) as exc:
            await self._drop()
            raise _unavailable(self._topic.name, exc) from exc
        return await self._report(waiting, refused)

    async def _enqueue(
        self, producer: AIOKafkaProducer, event: OutgoingEvent
    ) -> asyncio.Future[object]:
        future: asyncio.Future[object] = await producer.send(
            self._topic.name,
            value=event.body,
            key=event.order.encode(),
            headers=_headers(event),
        )
        return future

    async def _report(
        self,
        waiting: Sequence[tuple[OutgoingEvent, asyncio.Future[object]]],
        refused: dict[str, str],
    ) -> SendReport:
        confirmed: list[str] = []
        delayed: BaseException | None = None
        for event, future in waiting:
            try:
                await future
            except _REFUSED as exc:
                refused[event.id] = _refusal(exc)
            except (*_SPENT, KafkaError, OSError) as exc:
                delayed = exc
            else:
                confirmed.append(event.id)
        if delayed is not None and not confirmed:
            await self._drop()
            raise _unavailable(self._topic.name, delayed)
        if delayed is not None:
            await self._drop()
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
    headers = dict(event.headers)
    headers["fairlane-id"] = event.id
    return [(name, value.encode()) for name, value in headers.items()]


def _refusal(error: BaseException) -> str:
    too_large = (MessageSizeTooLargeError, RecordTooLargeError, RecordListTooLargeError)
    if isinstance(error, too_large):
        return (
            "Kafka refused the event because it is larger than the topic or the producer allows. "
            "Send a smaller event, or raise the topic limit."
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
    try:
        async with asyncio.timeout(CLOSE_SECONDS):
            await asyncio.shield(stopping)
    except TimeoutError:
        stopping.cancel()
        await producer.client.close()
        await asyncio.wait((stopping,))
    except asyncio.CancelledError:
        stopping.cancel()
        await producer.client.close()
        await asyncio.wait((stopping,))
        raise
    except (KafkaError, OSError):
        await producer.client.close()
        await asyncio.wait((stopping,))
