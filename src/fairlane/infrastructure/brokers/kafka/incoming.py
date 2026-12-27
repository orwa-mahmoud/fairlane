"""Takes records from Kafka topics and turns them into deliveries."""

import asyncio
import logging
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener, TopicPartition
from aiokafka.errors import (
    AuthenticationFailedError,
    CommitFailedError,
    GroupAuthorizationFailedError,
    KafkaError,
    TopicAuthorizationFailedError,
    UnknownTopicOrPartitionError,
)
from aiokafka.structs import ConsumerRecord

from fairlane.domain.bridges.brokers import Delivery
from fairlane.errors import BrokerError
from fairlane.infrastructure.brokers.kafka.connection import client_options
from fairlane.infrastructure.brokers.kafka.settings import KafkaSubscription

logger = logging.getLogger("fairlane.bridge")

RECEIVE_WAIT_MS: Final = 1_000
"""How long ``receive`` waits for a record before it returns nothing."""
KEEP_ALIVE_SECONDS: Final = 1.0
"""How often a paused consumer still polls, so Kafka keeps it in the group."""
DRAIN_SECONDS: Final = 5.0
"""How long a rebalance waits for records already handed out."""
MAX_POLL_INTERVAL_MS: Final = 300_000
"""aiokafka leaves the group when ``getmany`` is idle this long. Heartbeats alone do not keep it."""
FETCH_BYTES: Final = 50 * 1024 * 1024
"""Most bytes one fetch may bring from the cluster, the aiokafka default."""
PARTITION_FETCH_BYTES: Final = 1 * 1024 * 1024
"""Most bytes one fetch may bring from one partition, the aiokafka default."""


@dataclass(slots=True)
class _Held:
    """One record handed to the bridge and not yet forgotten."""

    delivery: Delivery
    partition: TopicPartition
    offset: int
    generation: int
    confirmed: bool = False


class KafkaMessages:
    """The records of the topics of one subscription."""

    def __init__(self, subscription: KafkaSubscription) -> None:
        self._subscription = subscription
        self._consumer: AIOKafkaConsumer | None = None
        self._keep_alive: asyncio.Task[None] | None = None
        self._polling = asyncio.Lock()
        self._committing = asyncio.Lock()
        self._held: dict[Delivery, _Held] = {}
        self._handed: dict[TopicPartition, list[int]] = defaultdict(list)
        self._generation: dict[TopicPartition, int] = defaultdict(int)
        self._next_commit: dict[TopicPartition, int] = {}
        self._changed = asyncio.Event()
        self._lost = False

    async def receive(self, room: int) -> Sequence[Delivery]:
        if room < 1:
            return []
        consumer = await self._ready()
        async with self._polling:
            self._resume(consumer)
            try:
                batch = await consumer.getmany(timeout_ms=RECEIVE_WAIT_MS, max_records=room)
            except asyncio.CancelledError:
                self._rewind(consumer)
                self._pause(consumer)
                raise
            except (KafkaError, OSError) as exc:
                await self._drop()
                raise _unavailable(exc) from exc
            deliveries = self._take(batch)
            self._pause(consumer)
            return deliveries

    async def confirm(self, deliveries: Sequence[Delivery]) -> None:
        consumer = self._consumer
        if consumer is None:
            raise BrokerError(_UNREACHABLE)
        partitions = self._mark_confirmed(deliveries)
        await self._commit_ready(consumer, partitions)

    async def give_back(self, deliveries: Sequence[Delivery]) -> None:
        consumer = self._consumer
        if consumer is None:
            raise BrokerError(_UNREACHABLE)
        async with self._polling:
            for partition, offset in self._forget_from(deliveries).items():
                if partition in consumer.assignment():
                    consumer.seek(partition, offset)
        self._changed.set()

    async def close(self) -> None:
        try:
            consumer = self._consumer
            if consumer is not None:
                await self._commit_ready(consumer, set(consumer.assignment()))
        finally:
            await self._drop()

    async def on_revoked(self, revoked: Sequence[TopicPartition]) -> None:
        """Commit what is safe, then forget records of partitions that are leaving."""
        consumer = self._consumer
        if consumer is None or not revoked:
            return
        try:
            await self._drain(revoked)
            await self._commit_ready(consumer, set(revoked))
        except BrokerError:
            self._lost = True
        self._forget_partitions(revoked)

    async def on_assigned(self, assigned: Sequence[TopicPartition]) -> None:
        """Start each new partition from its committed offset, and ignore older confirmations."""
        consumer = self._consumer
        if consumer is None:
            return
        try:
            for partition in assigned:
                self._generation[partition] += 1
                self._handed[partition] = []
                await self._place(consumer, partition)
        except (KafkaError, OSError):
            self._lost = True
        self._pause(consumer)

    async def _ready(self) -> AIOKafkaConsumer:
        if self._lost:
            await self._drop()
        if self._consumer is None:
            await self._connect()
        consumer = self._consumer
        if consumer is None:
            raise BrokerError(_UNREACHABLE)
        return consumer

    async def _connect(self) -> None:
        consumer = AIOKafkaConsumer(
            group_id=self._subscription.group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_interval_ms=MAX_POLL_INTERVAL_MS,
            fetch_max_bytes=FETCH_BYTES,
            max_partition_fetch_bytes=PARTITION_FETCH_BYTES,
            **client_options(self._subscription.cluster),
        )
        consumer.subscribe(list(self._subscription.topics), listener=_Rebalance(self))
        self._consumer = consumer
        try:
            await consumer.start()
        except asyncio.CancelledError:
            await self._drop()
            raise
        except (KafkaError, OSError) as exc:
            await self._drop()
            raise _unavailable(exc) from exc
        self._lost = False
        self._keep_alive = asyncio.create_task(self._stay_in_group())

    async def _stay_in_group(self) -> None:
        """Poll while paused. aiokafka heartbeats in the background, but still leaves after
        ``max_poll_interval_ms`` without ``getmany``. Pausing keeps that poll from reading records.
        """
        while self._consumer is not None:
            await asyncio.sleep(KEEP_ALIVE_SECONDS)
            consumer = self._consumer
            if consumer is None or not consumer.paused():
                continue
            async with self._polling:
                if self._consumer is None or not consumer.paused():
                    continue
                try:
                    await consumer.getmany(timeout_ms=0)
                except (KafkaError, OSError):
                    self._lost = True
                    return

    def _take(self, batch: dict[TopicPartition, list[ConsumerRecord]]) -> list[Delivery]:
        deliveries: list[Delivery] = []
        for partition, records in batch.items():
            generation = self._generation[partition]
            for record in records:
                delivery = _delivery(record)
                self._held[delivery] = _Held(delivery, partition, record.offset, generation)
                self._handed[partition].append(record.offset)
                deliveries.append(delivery)
        return deliveries

    def _mark_confirmed(self, deliveries: Sequence[Delivery]) -> set[TopicPartition]:
        partitions: set[TopicPartition] = set()
        for delivery in deliveries:
            held = self._held.get(delivery)
            if held is None or held.generation != self._generation[held.partition]:
                continue
            held.confirmed = True
            partitions.add(held.partition)
        self._changed.set()
        return partitions

    async def _commit_ready(
        self, consumer: AIOKafkaConsumer, partitions: set[TopicPartition]
    ) -> None:
        async with self._committing:
            planned = await self._plan_commits(consumer, partitions)
            if not planned:
                return
            try:
                await consumer.commit(
                    {partition: offset for partition, (offset, _) in planned.items()}
                )
            except CommitFailedError:
                return
            except (KafkaError, OSError) as exc:
                await self._drop()
                raise _unavailable(exc) from exc
            for partition, (offset, prefix) in planned.items():
                self._forget_prefix(partition, prefix)
                self._next_commit[partition] = offset

    async def _plan_commits(
        self, consumer: AIOKafkaConsumer, partitions: set[TopicPartition]
    ) -> dict[TopicPartition, tuple[int, int]]:
        assigned = consumer.assignment()
        planned: dict[TopicPartition, tuple[int, int]] = {}
        for partition in partitions:
            if partition not in assigned:
                continue
            ready = await self._ready_offset(consumer, partition)
            if ready is not None:
                planned[partition] = ready
        return planned

    async def _ready_offset(
        self, consumer: AIOKafkaConsumer, partition: TopicPartition
    ) -> tuple[int, int] | None:
        handed = self._handed[partition]
        held_by_offset = {
            held.offset: held for held in self._held.values() if held.partition == partition
        }
        prefix = 0
        while prefix < len(handed) and (
            (held := held_by_offset.get(handed[prefix])) is not None and held.confirmed
        ):
            prefix += 1
        if prefix == 0:
            return None
        if prefix < len(handed):
            return handed[prefix], prefix
        return await consumer.position(partition), prefix

    def _forget_prefix(self, partition: TopicPartition, prefix: int) -> None:
        forgotten = self._handed[partition][:prefix]
        self._handed[partition] = self._handed[partition][prefix:]
        for delivery, held in list(self._held.items()):
            if held.partition == partition and held.offset in forgotten:
                del self._held[delivery]

    def _forget_from(self, deliveries: Sequence[Delivery]) -> dict[TopicPartition, int]:
        first: dict[TopicPartition, int] = {}
        for delivery in deliveries:
            held = self._held.get(delivery)
            if held is None or held.generation != self._generation[held.partition]:
                continue
            current = first.get(held.partition)
            first[held.partition] = held.offset if current is None else min(current, held.offset)
        for partition, offset in first.items():
            self._handed[partition] = [item for item in self._handed[partition] if item < offset]
            for delivery, held in list(self._held.items()):
                if held.partition == partition and held.offset >= offset:
                    del self._held[delivery]
        return first

    def _forget_partitions(self, partitions: Sequence[TopicPartition]) -> None:
        gone = set(partitions)
        for partition in gone:
            self._generation[partition] += 1
            self._handed[partition] = []
            self._next_commit.pop(partition, None)
        for delivery, held in list(self._held.items()):
            if held.partition in gone:
                del self._held[delivery]
        self._changed.set()

    async def _place(self, consumer: AIOKafkaConsumer, partition: TopicPartition) -> None:
        committed = await consumer.committed(partition)
        beginning = (await consumer.beginning_offsets([partition]))[partition]
        if committed is not None and committed < beginning:
            logger.warning(
                "Kafka retention removed records of %s partition %s before they were stored. "
                "Reading continues at the earliest record that is left.",
                partition.topic,
                partition.partition,
            )
            consumer.seek(partition, beginning)
            self._next_commit[partition] = beginning
            return
        self._next_commit[partition] = beginning if committed is None else committed

    async def _drain(self, partitions: Sequence[TopicPartition]) -> None:
        wanted = set(partitions)
        try:
            async with asyncio.timeout(DRAIN_SECONDS):
                while self._unconfirmed(wanted):
                    self._changed.clear()
                    if self._unconfirmed(wanted):
                        await self._changed.wait()
        except TimeoutError:
            return

    def _unconfirmed(self, partitions: set[TopicPartition]) -> bool:
        return any(
            held.partition in partitions and not held.confirmed for held in self._held.values()
        )

    def _rewind(self, consumer: AIOKafkaConsumer) -> None:
        for partition in consumer.assignment():
            offset = self._next_commit.get(partition)
            if offset is not None:
                consumer.seek(partition, offset)
        self._held.clear()
        self._handed.clear()

    def _pause(self, consumer: AIOKafkaConsumer) -> None:
        waiting = consumer.assignment() - consumer.paused()
        if waiting:
            consumer.pause(*waiting)

    def _resume(self, consumer: AIOKafkaConsumer) -> None:
        paused = consumer.paused()
        if paused:
            consumer.resume(*paused)

    async def _drop(self) -> None:
        keep_alive = self._keep_alive
        self._keep_alive = None
        if keep_alive is not None:
            keep_alive.cancel()
            await asyncio.gather(keep_alive, return_exceptions=True)
        consumer = self._consumer
        self._consumer = None
        self._held.clear()
        self._handed.clear()
        self._next_commit.clear()
        if consumer is not None:
            await consumer.stop()


class _Rebalance:
    def __init__(self, messages: KafkaMessages) -> None:
        self._messages = messages

    async def on_partitions_revoked(self, revoked: Sequence[TopicPartition]) -> None:
        await self._messages.on_revoked(revoked)

    async def on_partitions_assigned(self, assigned: Sequence[TopicPartition]) -> None:
        await self._messages.on_assigned(assigned)


ConsumerRebalanceListener.register(_Rebalance)


def _delivery(record: ConsumerRecord[bytes | None, bytes | None]) -> Delivery:
    return Delivery(
        body=record.value or b"",
        position=f"{record.topic}/{record.partition}/{record.offset}",
        headers=_headers(record),
        order=_order(record),
    )


def _headers(record: ConsumerRecord[bytes | None, bytes | None]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for name, value in record.headers:
        if value is None:
            continue
        try:
            headers[name] = value.decode()
        except UnicodeDecodeError:
            continue
    return headers


def _order(record: ConsumerRecord[bytes | None, bytes | None]) -> str | None:
    if record.key is None:
        return None
    try:
        key = record.key.decode()
    except UnicodeDecodeError:
        key = record.key.hex()
    return f"{record.partition}:{key}"


_UNREACHABLE: Final = "Kafka cannot be reached. Check that it runs and the addresses in servers."


def _unavailable(cause: BaseException) -> BrokerError:
    if isinstance(cause, AuthenticationFailedError):
        text = "Kafka refused the sign-in. Check the user, the password and the mechanism."
    elif isinstance(cause, TopicAuthorizationFailedError | GroupAuthorizationFailedError):
        text = "This user may not read from Kafka. Give it read rights on the topics and the group."
    elif isinstance(cause, UnknownTopicOrPartitionError):
        text = "A Kafka topic of this intake does not exist. Create it, or correct the names."
    else:
        text = _UNREACHABLE
    return BrokerError(text)
