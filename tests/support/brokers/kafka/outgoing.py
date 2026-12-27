"""A topic of its own on the Kafka cluster under test."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, override
from uuid import uuid4

from aiokafka import AIOKafkaConsumer

from fairlane.brokers import Kafka, KafkaTopic
from support.brokers import DestinationUnderTest
from support.brokers.kafka.server import (
    REQUEST_MILLISECONDS,
    KafkaProxy,
    create_topic,
    delete_topic,
    proxied,
)


class Destination(DestinationUnderTest):
    """A topic that belongs to one test."""

    destination: KafkaTopic

    def __init__(self, url: str, servers: list[str], name: str, proxy: KafkaProxy) -> None:
        cluster = Kafka(servers=servers)
        self.destination = KafkaTopic(cluster=cluster, name=name)
        self._cluster = cluster
        self._url = url
        self._name = name
        self._proxy = proxy
        self._extra: list[str] = []

    @override
    async def arrived(self) -> list[bytes]:
        return [record.value for record in await read_records([self._url], self._name)]

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._proxy.cut()
        try:
            yield
        finally:
            self._proxy.restore()

    async def make_topic(
        self, name: str | None = None, *, max_message_bytes: int | None = None
    ) -> KafkaTopic:
        """Create another topic of this test, optionally with a smaller size limit."""
        chosen = name or f"fairlane-{uuid4()}"
        await create_topic(self._url, chosen, max_message_bytes=max_message_bytes)
        self._extra.append(chosen)
        return KafkaTopic(cluster=self._cluster, name=chosen)

    async def remove_topic(self, name: str) -> None:
        await delete_topic(self._url, name)
        if name in self._extra:
            self._extra.remove(name)


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[Destination]:
    name = f"fairlane-{uuid4()}"
    async with proxied(url) as (proxy, servers):
        await create_topic(url, name)
        destination = Destination(url, servers, name, proxy)
        try:
            yield destination
        finally:
            await delete_topic(url, name)
            for extra in destination._extra:
                await delete_topic(url, extra)


async def read_records(servers: list[str], topic: str) -> list[Any]:
    """Return every record of the topic, partition by partition, from the first offset."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=servers,
        group_id=f"fairlane-{uuid4()}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=REQUEST_MILLISECONDS,
    )
    try:
        await consumer.start()
        assigned = sorted(consumer.assignment(), key=lambda part: part.partition)
        if not assigned:
            return []
        await consumer.seek_to_beginning()
        ends = await consumer.end_offsets(assigned)
        found: list[Any] = []
        while await _behind(consumer, assigned, ends):
            batch = await consumer.getmany(*assigned, timeout_ms=REQUEST_MILLISECONDS)
            for records in batch.values():
                found.extend(records)
        found.sort(key=lambda record: (record.partition, record.offset))
        return found
    finally:
        await consumer.stop()


async def _behind(consumer: AIOKafkaConsumer, assigned: list[Any], ends: dict[Any, int]) -> bool:
    for part in assigned:
        if await consumer.position(part) < ends[part]:
            return True
    return False
