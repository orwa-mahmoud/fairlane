"""Takes records from Kafka topics and turns them into deliveries."""

import asyncio
import logging
from collections import defaultdict
from collections.abc import AsyncIterator, Collection, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from typing import Final

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import (
    CommitFailedError,
    KafkaError,
    NoOffsetForPartitionError,
    OffsetOutOfRangeError,
)
from aiokafka.structs import ConsumerRecord

from fairlane.domain.bridges.brokers import Delivery
from fairlane.infrastructure.brokers.kafka.connection import client_options, kafka_error
from fairlane.infrastructure.brokers.kafka.settings import KafkaSubscription

logger = logging.getLogger("fairlane.bridge")
type _Record = ConsumerRecord[bytes | None, bytes | None]

RECEIVE_MILLISECONDS: Final = 1_000
"""How long ``receive`` waits for a record before it returns nothing."""
LONGEST_PAUSE_MILLISECONDS: Final = 28 * 24 * 60 * 60 * 1_000
"""How long a full intake may take no records and still keep its partitions, four weeks.

Kafka notices a process that has died by its missing heartbeats, long before that.
"""


class KafkaMessages:
    """The records of the topics of one subscription."""

    def __init__(self, subscription: KafkaSubscription) -> None:
        self._subscription = subscription
        self._consumer: AIOKafkaConsumer | None = None
        self._held: dict[Delivery, _Record] = {}

    async def receive(self, room: int) -> Sequence[Delivery]:
        async with self._leaving_on_trouble():
            consumer = self._consumer or await self._connect()
            arrived = await _next_records(consumer, room)
        taken = {_delivery(record): record for records in arrived.values() for record in records}
        self._held.update(taken)
        return list(taken)

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        """Commit up to the first record that is still held, never past it."""
        done = self._let_go(deliveries)
        held = _offsets(self._held.values())
        next_offsets = {
            partition: min(held[partition]) if partition in held else max(offsets) + 1
            for partition, offsets in done.items()
        }
        if self._consumer is not None and next_offsets:
            async with self._leaving_on_trouble():
                # The partitions may belong to another consumer by now, which reads them again.
                with suppress(CommitFailedError):
                    await self._consumer.commit(next_offsets)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        """Read again from the first record that was not stored."""
        if self._consumer is not None:
            async with self._leaving_on_trouble():
                for partition, offsets in self._let_go(deliveries).items():
                    self._consumer.seek(partition, min(offsets))

    async def close(self) -> None:
        """Leave the group. What was not confirmed comes again."""
        consumer, self._consumer = self._consumer, None
        self._held.clear()
        if consumer is not None:
            await consumer.stop()

    async def on_partitions_revoked(self, revoked: Collection[TopicPartition]) -> None:
        """Forget records of partitions that another consumer may read now."""
        self._held = {
            delivery: record
            for delivery, record in self._held.items()
            if _partition(record) not in revoked
        }

    async def on_partitions_assigned(self, assigned: Collection[TopicPartition]) -> None:
        """Do nothing: reading starts at the committed offsets."""

    async def _connect(self) -> AIOKafkaConsumer:
        self._consumer = consumer = AIOKafkaConsumer(
            group_id=self._subscription.group,
            enable_auto_commit=False,
            auto_offset_reset="none",
            max_poll_interval_ms=LONGEST_PAUSE_MILLISECONDS,
            **client_options(self._subscription.cluster),
        )
        consumer.subscribe(list(self._subscription.topics), listener=self)
        await consumer.start()
        return consumer

    def _let_go(self, deliveries: Sequence[Delivery]) -> Mapping[TopicPartition, list[int]]:
        """Stop holding deliveries, and return their offsets."""
        return _offsets(self._held.pop(each) for each in deliveries if each in self._held)

    @asynccontextmanager
    async def _leaving_on_trouble(self) -> AsyncIterator[None]:
        """Leave the group after an error or a stop, so that nothing half taken is passed over."""
        try:
            yield
        except (KafkaError, OSError) as exc:
            await self.close()
            raise kafka_error(exc, *self._subscription.topics) from exc
        except asyncio.CancelledError:
            await self.close()
            raise


# aiokafka tells only what it knows as a listener about partitions that go.
ConsumerRebalanceListener.register(KafkaMessages)


async def _next_records(
    consumer: AIOKafkaConsumer, room: int
) -> Mapping[TopicPartition, Sequence[_Record]]:
    """Return the next records, or none when a partition first has to go to its beginning."""
    try:
        records: Mapping[TopicPartition, Sequence[_Record]] = await consumer.getmany(
            timeout_ms=RECEIVE_MILLISECONDS, max_records=room
        )
    except NoOffsetForPartitionError as new:
        await consumer.seek_to_beginning(*new.args)
    except OffsetOutOfRangeError as gone:
        (partitions,) = gone.args
        logger.warning(
            "Kafka deleted records before they were stored, because the topic does not keep them "
            "longer. Reading goes on at the oldest record left in %s.",
            ", ".join(f"{topic}/{number}" for topic, number in partitions),
        )
        await consumer.seek_to_beginning(*partitions)
    else:
        return records
    return {}


def _partition(record: _Record) -> TopicPartition:
    return TopicPartition(record.topic, record.partition)


def _offsets(records: Iterable[_Record]) -> dict[TopicPartition, list[int]]:
    offsets: dict[TopicPartition, list[int]] = defaultdict(list)
    for record in records:
        offsets[_partition(record)].append(record.offset)
    return offsets


def _delivery(record: _Record) -> Delivery:
    return Delivery(
        body=record.value or b"",
        position=f"{record.topic}/{record.partition}/{record.offset}",
        headers={
            name: value.decode(errors="replace")
            for name, value in record.headers
            if value is not None
        },
        order=None if record.key is None else f"{record.topic}/{record.key.hex()}",
    )
