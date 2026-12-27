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
_TOO_LARGE: Final = (MessageSizeTooLargeError, RecordTooLargeError, RecordListTooLargeError)
_REFUSED: Final = (*_TOO_LARGE, PolicyViolationError)


@dataclass(slots=True)
class _Answers:
    """What Kafka said about the events of one call."""

    confirmed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    lost: Exception | None = None

    def add(self, event: OutgoingEvent, error: BaseException | None) -> None:
        if error is None:
            self.confirmed.append(event.id)
        elif isinstance(error, _REFUSED):
            self.refused[event.id] = _refusal(error)
        elif isinstance(error, KafkaError | OSError):
            self.lost = error
        else:
            raise error


class KafkaPublisher:
    """Sends events to one topic. The key is the ordering key of the event."""

    def __init__(self, topic: KafkaTopic) -> None:
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        answers = _Answers()
        try:
            async with asyncio.timeout(PUBLISH_SECONDS) as limit:
                await self._send(events, answers)
                if len(events) > 1:
                    await self._send_refused_alone(events, answers)
        except TimeoutError:
            if not limit.expired():
                raise
        except BaseException:
            await self.close()
            raise
        if len(answers.confirmed) + len(answers.refused) < len(events):
            await self.close()  # A new producer does not send the unanswered events by itself.
        if answers.confirmed or answers.refused:
            return SendReport(confirmed=answers.confirmed, refused=answers.refused)
        if answers.lost is not None:
            raise kafka_error(answers.lost, self._topic.name) from answers.lost
        raise BrokerError(
            f"Kafka did not confirm events on topic {self._topic.name!r} in time. "
            "Check that the cluster runs and that the topic has in-sync replicas."
        )

    async def close(self) -> None:
        producer = self._producer
        self._producer = None
        if producer is not None:
            await _stop(producer)

    async def _send(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        """Send events together and note each answer, also of a send that is cut short."""
        producer = await self._ready()
        sent: list[tuple[OutgoingEvent, asyncio.Future[object]]] = []
        try:
            for event in events:
                try:
                    answer = await producer.send(
                        self._topic.name,
                        value=event.body,
                        key=event.order.encode(),
                        headers=[(name, value.encode()) for name, value in event.headers.items()],
                    )
                except (KafkaError, OSError) as exc:
                    answers.add(event, exc)
                else:
                    sent.append((event, answer))
                if answers.lost is not None:
                    break
            if sent:
                await asyncio.wait([answer for _, answer in sent])
        finally:
            for event, answer in sent:
                if answer.done() and not answer.cancelled():
                    answers.add(event, answer.exception())

    async def _send_refused_alone(self, events: Sequence[OutgoingEvent], answers: _Answers) -> None:
        """Find the event that is too large: Kafka refuses all that travelled with it."""
        for event in events:
            if event.id in answers.refused and answers.lost is None:
                del answers.refused[event.id]
                await self._send([event], answers)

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
            raise kafka_error(exc, self._topic.name) from exc
        except BaseException:
            await _stop(producer)
            raise
        self._producer = producer
        return producer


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
