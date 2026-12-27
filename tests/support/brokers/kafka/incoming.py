"""A topic of its own on the Kafka cluster under test."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import override
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.admin.records_to_delete import RecordsToDelete

from fairlane.brokers import Kafka, KafkaSubscription
from support.brokers import QueueUnderTest
from support.brokers.kafka.server import PARTITIONS, create_topic, delete_topic, proxied
from support.proxy import Proxy
from support.workers import until


class Queue(QueueUnderTest):
    def __init__(
        self,
        servers: str,
        topic: str,
        group: str,
        producer: AIOKafkaProducer,
        proxy: Proxy,
    ) -> None:
        self.servers = servers
        self.topic = topic
        self.group = group
        self.producer = producer
        self.proxy = proxy
        self.queue = KafkaSubscription(
            cluster=Kafka(servers=[f"127.0.0.1:{proxy.port}"]),
            topics=[topic],
            group=group,
        )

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
        admin = AIOKafkaAdminClient(bootstrap_servers=self.servers)
        await admin.start()
        try:
            described = await admin.describe_consumer_groups([self.group])
        finally:
            await admin.close()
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
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self.servers,
            group_id=self.group,
            enable_auto_commit=False,
        )
        partitions = [TopicPartition(self.topic, number) for number in range(PARTITIONS)]
        consumer.assign(partitions)
        await consumer.start()
        try:
            ends = await consumer.end_offsets(partitions)
            left = 0
            for partition in partitions:
                committed = await consumer.committed(partition)
                start = 0 if committed is None else committed
                left += max(0, ends[partition] - start)
            return left
        finally:
            await consumer.stop()

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self.proxy.cut()
        try:
            yield
        finally:
            self.proxy.restore()


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[QueueUnderTest]:
    topic = f"fairlane-{uuid4()}"
    await create_topic(url, topic)
    producer = AIOKafkaProducer(bootstrap_servers=url)
    await producer.start()
    try:
        async with proxied(url) as (proxy, _):
            yield Queue(url, topic, f"fairlane-{uuid4()}", producer, proxy)
    finally:
        await producer.stop()
        await delete_topic(url, topic)
