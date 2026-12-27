"""Takes records from Kafka topics and turns them into deliveries."""

import asyncio
import logging
from collections.abc import Sequence
from typing import Final

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import (
    CommitFailedError,
    IllegalStateError,
    KafkaError,
    NoOffsetForPartitionError,
    OffsetOutOfRangeError,
)
from aiokafka.structs import ConsumerRecord

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.connection import broker_error, client_options
from fairlane.infrastructure.brokers.kafka.settings import KafkaSubscription

logger = logging.getLogger("fairlane.bridge")
type _Record = ConsumerRecord[bytes | None, bytes | None]

RECEIVE_WAIT_MS: Final = 1_000
"""How long ``receive`` waits for a record before it returns nothing."""
MAX_POLL_INTERVAL_MS: Final = 28 * 24 * 60 * 60 * 1_000
"""How long Kafka keeps this member when ``receive`` is not called.

Heartbeats run on their own. aiokafka still leaves the group when ``getmany`` has
been idle this long. A few weeks covers a full intake. ``rebalance_timeout_ms``
stays the session timeout, so a rebalance is not held for this interval.
"""
FETCH_BYTES: Final = 50 * 1024 * 1024
"""Most bytes one fetch may bring from the cluster, the aiokafka default."""
PARTITION_FETCH_BYTES: Final = 1 * 1024 * 1024
"""Most bytes one fetch may bring from one partition, the aiokafka default."""
_UNREACHABLE: Final = "Kafka cannot be reached. Check that it runs and the addresses in servers."


class KafkaMessages:
    """The records of the topics of one subscription."""

    def __init__(self, subscription: KafkaSubscription) -> None:
        self._subscription = subscription
        self._consumer: AIOKafkaConsumer | None = None
        self._held: dict[Delivery, _Record] = {}

    async def receive(self, room: int) -> Sequence[Delivery]:
        if room < 1:
            return []
        try:
            batch = await self._batch(await self._ready(), room)
        except asyncio.CancelledError:
            await self._stop()
            raise
        except (KafkaError, OSError) as exc:
            await self._drop()
            raise broker_error(exc) from exc
        deliveries: list[Delivery] = []
        for records in batch.values():
            for record in records:
                delivery = _delivery(record)
                self._held[delivery] = record
                deliveries.append(delivery)
        return deliveries

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        consumer = self._require()
        taken = self._take_out(deliveries)
        assigned = consumer.assignment()
        offsets: dict[TopicPartition, int] = {}
        for partition, last in taken.items():
            if partition not in assigned:
                continue
            left = [
                record.offset
                for record in self._held.values()
                if TopicPartition(record.topic, record.partition) == partition
            ]
            offsets[partition] = min(left) if left else last + 1
        if not offsets:
            return
        try:
            await consumer.commit(offsets)
        except CommitFailedError:
            # The partitions belong to another consumer by now.
            return
        except (KafkaError, OSError) as exc:
            await self._drop()
            raise broker_error(exc) from exc

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        consumer = self._require()
        first: dict[TopicPartition, int] = {}
        for delivery in deliveries:
            record = self._held.pop(delivery, None)
            if record is None:
                continue
            partition = TopicPartition(record.topic, record.partition)
            first[partition] = min(first.get(partition, record.offset), record.offset)
        for partition, offset in first.items():
            if partition not in consumer.assignment():
                continue
            try:
                consumer.seek(partition, offset)
            except IllegalStateError:
                continue

    async def close(self) -> None:
        await self._drop()

    async def _ready(self) -> AIOKafkaConsumer:
        if self._consumer is None:
            await self._connect()
        return self._require()

    def _require(self) -> AIOKafkaConsumer:
        if self._consumer is None:
            raise BrokerError(_UNREACHABLE)
        return self._consumer

    async def _connect(self) -> None:
        consumer = AIOKafkaConsumer(
            group_id=self._subscription.group,
            enable_auto_commit=False,
            auto_offset_reset="none",
            max_poll_interval_ms=MAX_POLL_INTERVAL_MS,
            fetch_max_bytes=FETCH_BYTES,
            max_partition_fetch_bytes=PARTITION_FETCH_BYTES,
            **client_options(self._subscription.cluster),
        )
        consumer.subscribe(list(self._subscription.topics), listener=self)
        self._consumer = consumer
        try:
            await consumer.start()
        except asyncio.CancelledError:
            await self._stop()
            raise
        except (KafkaError, OSError) as exc:
            await self._drop()
            raise broker_error(exc) from exc

    async def _batch(
        self, consumer: AIOKafkaConsumer, room: int
    ) -> dict[TopicPartition, list[_Record]]:
        reset: set[TopicPartition] = set()
        while True:
            try:
                batch: dict[TopicPartition, list[_Record]] = await consumer.getmany(
                    timeout_ms=RECEIVE_WAIT_MS, max_records=room
                )
            except OffsetOutOfRangeError as exc:
                offsets = exc.args[0]
                partitions = tuple(offsets) if isinstance(offsets, dict) else ()
                await self._beginning(consumer, partitions, reset, lost=True)
            except NoOffsetForPartitionError as exc:
                partition = exc.args[0]
                if not isinstance(partition, TopicPartition):
                    raise
                await self._beginning(consumer, (partition,), reset, lost=False)
            else:
                return batch

    async def _beginning(
        self,
        consumer: AIOKafkaConsumer,
        partitions: Sequence[TopicPartition],
        reset: set[TopicPartition],
        *,
        lost: bool,
    ) -> None:
        fresh = [partition for partition in partitions if partition not in reset]
        if not fresh:
            raise OffsetOutOfRangeError({}) if lost else NoOffsetForPartitionError(partitions[0])
        if lost:
            logger.warning(
                "Kafka retention removed records before they were stored. "
                "Reading continues at the earliest record that is left."
            )
        reset.update(fresh)
        await consumer.seek_to_beginning(*fresh)

    def _take_out(self, deliveries: Sequence[Delivery]) -> dict[TopicPartition, int]:
        last: dict[TopicPartition, int] = {}
        for delivery in deliveries:
            record = self._held.pop(delivery, None)
            if record is None:
                continue
            partition = TopicPartition(record.topic, record.partition)
            last[partition] = max(last.get(partition, record.offset), record.offset)
        return last

    async def _drop(self) -> None:
        try:
            await self._stop()
        except (KafkaError, OSError) as exc:
            raise broker_error(exc) from exc

    async def _stop(self) -> None:
        consumer = self._consumer
        self._consumer = None
        self._held.clear()
        if consumer is not None:
            await consumer.stop()

    async def on_partitions_revoked(self, revoked: Sequence[TopicPartition]) -> None:
        gone = set(revoked)
        for delivery, record in list(self._held.items()):
            if TopicPartition(record.topic, record.partition) in gone:
                del self._held[delivery]

    async def on_partitions_assigned(self, assigned: Sequence[TopicPartition]) -> None:
        return


ConsumerRebalanceListener.register(KafkaMessages)


def _delivery(record: _Record) -> Delivery:
    return Delivery(
        body=record.value or b"",
        position=f"{record.topic}/{record.partition}/{record.offset}",
        headers=_headers(record),
        order=_order(record),
    )


def _headers(record: _Record) -> dict[str, str]:
    headers: dict[str, str] = {}
    for name, value in record.headers:
        if value is None:
            continue
        try:
            headers[name] = value.decode()
        except UnicodeDecodeError:
            continue
    return headers


def _order(record: _Record) -> str | None:
    if record.key is None:
        return None
    try:
        key = record.key.decode()
    except UnicodeDecodeError:
        key = record.key.hex()
    return f"{record.partition}:{key}"
