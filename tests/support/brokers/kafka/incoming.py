"""A topic of its own on the Kafka cluster under test."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import override
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.admin.records_to_delete import RecordsToDelete

from fairlane.brokers import Kafka, KafkaSubscription
from support.brokers import QueueUnderTest
from support.brokers.kafka.server import (
    PARTITIONS,
    KafkaProxy,
    create_topic,
    delete_topic,
    proxied,
)
from support.workers import until


class Queue(QueueUnderTest):
    """A topic and a consumer group that belong to one test."""

    queue: KafkaSubscription

    def __init__(
        self,
        servers: str,
        topic: str,
        group: str,
        producer: AIOKafkaProducer,
        proxy: KafkaProxy,
        *,
        admin: AIOKafkaAdminClient,
    ) -> None:
        self.servers = servers
        self.topic = topic
        self.group = group
        self.producer = producer
        self.proxy = proxy
        self.admin = admin
        self.queue = KafkaSubscription(
            cluster=Kafka(servers=[f"127.0.0.1:{proxy.port}"]),
            topics=[topic],
            group=group,
        )

    def with_group(self, group: str) -> KafkaSubscription:
        """Return the same topics, read by another consumer group."""
        return replace(self.queue, group=group)

    @override
    async def put(self, body: bytes, *, order: str | None = None) -> None:
        key = None if order is None else order.encode()
        await self.producer.send_and_wait(self.topic, body, key=key)

    async def put_to(self, partition: int, body: bytes, *, order: str | None = None) -> None:
        key = None if order is None else order.encode()
        await self.producer.send_and_wait(self.topic, body, key=key, partition=partition)

    async def committed(self, partition: int) -> int | None:
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.servers,
            group_id=self.group,
            enable_auto_commit=False,
        )
        topic_partition = TopicPartition(self.topic, partition)
        consumer.assign([topic_partition])
        await consumer.start()
        try:
            offset = await consumer.committed(topic_partition)
            return None if offset is None else int(offset)
        finally:
            await consumer.stop()

    async def lag(self, group: str | None = None) -> dict[int, int]:
        """Return, for each partition, the end offset minus the committed offset."""
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.servers,
            group_id=self.group if group is None else group,
            enable_auto_commit=False,
        )
        partitions = [TopicPartition(self.topic, number) for number in range(PARTITIONS)]
        consumer.assign(partitions)
        await consumer.start()
        try:
            ends = await consumer.end_offsets(partitions)
            found: dict[int, int] = {}
            for partition in partitions:
                committed = await consumer.committed(partition)
                start = 0 if committed is None else committed
                found[partition.partition] = max(0, ends[partition] - start)
            return found
        finally:
            await consumer.stop()

    async def records(self) -> int:
        """Return how many records the topic still holds."""
        consumer = AIOKafkaConsumer(bootstrap_servers=self.servers, enable_auto_commit=False)
        partitions = [TopicPartition(self.topic, number) for number in range(PARTITIONS)]
        consumer.assign(partitions)
        await consumer.start()
        try:
            beginnings = await consumer.beginning_offsets(partitions)
            ends = await consumer.end_offsets(partitions)
            return sum(ends[part] - beginnings[part] for part in partitions)
        finally:
            await consumer.stop()

    async def reset_offsets(self) -> None:
        """Commit the earliest offset of each partition, so the group reads the topic again."""
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.servers,
            group_id=self.group,
            enable_auto_commit=False,
        )
        partitions = [TopicPartition(self.topic, number) for number in range(PARTITIONS)]
        consumer.assign(partitions)
        await consumer.start()
        try:
            beginnings = await consumer.beginning_offsets(partitions)
            await consumer.commit(dict(beginnings))
        finally:
            await consumer.stop()

    async def delete_before(self, partition: int, offset: int) -> None:
        admin = AIOKafkaAdminClient(bootstrap_servers=self.servers)
        await admin.start()
        topic_partition = TopicPartition(self.topic, partition)
        try:
            await admin.delete_records({topic_partition: RecordsToDelete(offset)})
        finally:
            await admin.close()

        async def gone() -> bool:
            consumer = AIOKafkaConsumer(bootstrap_servers=self.servers, enable_auto_commit=False)
            consumer.assign([topic_partition])
            await consumer.start()
            try:
                beginning = await consumer.beginning_offsets([topic_partition])
                return int(beginning[topic_partition]) >= offset
            finally:
                await consumer.stop()

        await until(gone)

    async def assigned_members(self) -> int:
        described = await self.admin.describe_consumer_groups([self.group])
        group = described[0].groups[0]
        members = group.members if hasattr(group, "members") else group[5]
        assigned = 0
        for member in members:
            assignment = (
                member.member_assignment if hasattr(member, "member_assignment") else member[4]
            )
            if assignment:
                assigned += 1
        return assigned

    @override
    async def unconfirmed(self) -> int:
        return sum((await self.lag()).values())

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self.proxy.cut()
        try:
            yield
        finally:
            self.proxy.restore()

    @asynccontextmanager
    async def coordinator_away(self) -> AsyncIterator[None]:
        self.proxy.cut_coordinator()
        try:
            yield
        finally:
            self.proxy.restore_coordinator()


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[QueueUnderTest]:
    topic = f"fairlane-{uuid4()}"
    await create_topic(url, topic)
    producer = AIOKafkaProducer(bootstrap_servers=url)
    admin = AIOKafkaAdminClient(bootstrap_servers=url)
    await producer.start()
    await admin.start()
    try:
        async with proxied(url) as (proxy, _):
            yield Queue(url, topic, f"fairlane-{uuid4()}", producer, proxy, admin=admin)
    finally:
        await producer.stop()
        await admin.close()
        await delete_topic(url, topic)
