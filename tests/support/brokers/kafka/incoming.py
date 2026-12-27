"""A topic of its own on the Kafka cluster set aside for these tests.

Kafka tells a consumer the address it advertises, which is not the proxy. Connections of the
bridge to that address are sent through the proxy, so cutting the proxy cuts the bridge. The
producer of the test talks to Kafka itself, so ``put`` still works while the bridge is cut off.
"""

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import override
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.admin.records_to_delete import RecordsToDelete
from aiokafka.conn import AIOKafkaConnection

from fairlane.brokers import Kafka, KafkaSubscription
from support.brokers import QueueUnderTest
from support.proxy import Proxy, proxy_to
from support.workers import until

PARTITIONS = 3
REPLICATION = 1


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
            return await consumer.committed(topic_partition)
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
                return beginning[topic_partition] >= offset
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
    topic = f"fairlane-{uuid4().hex}"
    group = f"fairlane-{uuid4().hex}"
    host, port = _host_port(url)
    await _create_topic(url, topic)
    producer = AIOKafkaProducer(bootstrap_servers=url)
    await producer.start()
    try:
        async with proxy_to(host, port) as proxy:
            with _through_proxy(host, port, proxy.port):
                yield Queue(url, topic, group, producer, proxy)
    finally:
        await producer.stop()
        await _delete_topic(url, topic)


@contextmanager
def _through_proxy(host: str, port: int, proxy_port: int) -> Iterator[None]:
    original = AIOKafkaConnection.connect

    async def connect(connection: AIOKafkaConnection) -> object:
        if (
            connection._client_id == "fairlane"
            and connection.host == host
            and connection.port == port
        ):
            connection._host = "127.0.0.1"
            connection._port = proxy_port
        return await original(connection)

    AIOKafkaConnection.connect = connect
    try:
        yield
    finally:
        AIOKafkaConnection.connect = original


def _host_port(url: str) -> tuple[str, int]:
    host, _, port = url.rpartition(":")
    return host, int(port)


async def _create_topic(url: str, topic: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=url)
    await admin.start()
    try:
        await admin.create_topics([NewTopic(topic, PARTITIONS, REPLICATION)])
        await _topic_ready(admin, topic)
    finally:
        await admin.close()


async def _delete_topic(url: str, topic: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=url)
    await admin.start()
    try:
        await admin.delete_topics([topic])
    finally:
        await admin.close()


async def _topic_ready(admin: AIOKafkaAdminClient, topic: str) -> None:
    async def ready() -> bool:
        described = await admin.describe_topics([topic])
        return bool(described) and described[0].get("error_code", 1) == 0

    await until(ready)
