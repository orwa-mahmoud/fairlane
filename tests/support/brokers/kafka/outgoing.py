"""A topic of its own on the Kafka cluster under test."""

import asyncio
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from typing import Any, override
from unittest.mock import patch
from uuid import uuid4

from aiokafka import AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.client import create_conn as open_connection
from aiokafka.errors import for_code

from fairlane.brokers import Kafka, KafkaTopic
from support.brokers import DestinationUnderTest
from support.proxy import Proxy, proxy_to

PARTITIONS = 3
REQUEST_MILLISECONDS = 10_000


class _Destination(DestinationUnderTest):
    def __init__(self, servers: list[str], name: str, proxy: Proxy) -> None:
        self.destination = KafkaTopic(cluster=Kafka(servers=servers), name=name)
        self._servers = servers
        self._name = name
        self._proxy = proxy

    @override
    async def arrived(self) -> list[bytes]:
        return [record.value for record in await read_records(self._servers, self._name)]

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._proxy.cut()
        try:
            yield
        finally:
            self._proxy.restore()


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[_Destination]:
    host, port = _address(url)
    name = f"fairlane-{uuid4()}"
    async with proxy_to(host, port) as proxy:
        servers = [f"127.0.0.1:{proxy.port}"]
        with patch("aiokafka.client.create_conn", _through(proxy, host, port)):
            await _create(url, name)
            try:
                yield _Destination(servers, name, proxy)
            finally:
                await _delete(url, name)


async def read_records(servers: list[str], topic: str) -> list[Any]:
    """Return every record of the topic, partition by partition, from the first offset."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=servers,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=REQUEST_MILLISECONDS,
    )
    await consumer.start()
    try:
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
        await _stop_consumer(consumer)


def _address(url: str) -> tuple[str, int]:
    host, _, port = url.rpartition(":")
    return host, int(port)


def _through(proxy: Proxy, host: str, port: int) -> Callable[..., Coroutine[Any, Any, Any]]:
    """Send every connection that Kafka advertises through the proxy of this test."""

    async def create_conn(target: str, number: int, **options: Any) -> Any:
        if (target, int(number)) in {(host, port), ("localhost", port), ("127.0.0.1", port)}:
            target, number = "127.0.0.1", proxy.port
        return await open_connection(target, number, **options)

    return create_conn


async def _create(url: str, name: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=url, request_timeout_ms=REQUEST_MILLISECONDS)
    await admin.start()
    try:
        response = await admin.create_topics([NewTopic(name, PARTITIONS, 1)])
        _raise_topic_error(response)
        await _wait_for_topic(admin, name)
    finally:
        await admin.close()


async def _delete(url: str, name: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=url, request_timeout_ms=REQUEST_MILLISECONDS)
    await admin.start()
    try:
        await admin.delete_topics([name])
    finally:
        await admin.close()


async def _wait_for_topic(admin: AIOKafkaAdminClient, name: str) -> None:
    async with asyncio.timeout(REQUEST_MILLISECONDS / 1000):
        while True:
            topics = await admin.describe_topics([name])
            if topics and topics[0]["partitions"]:
                return
            await asyncio.sleep(0.05)


def _raise_topic_error(response: Any) -> None:
    for error in response.topic_errors:
        code = error[1]
        if code:
            raise for_code(code)(error[0])


async def _behind(consumer: AIOKafkaConsumer, assigned: list[Any], ends: dict[Any, int]) -> bool:
    for part in assigned:
        if await consumer.position(part) < ends[part]:
            return True
    return False


async def _stop_consumer(consumer: AIOKafkaConsumer) -> None:
    """Close the consumer. aiokafka 0.15 raises CancelledError from a no-group stop."""
    stopping = asyncio.create_task(consumer.stop())
    await asyncio.wait((stopping,))
    if stopping.cancelled() or isinstance(stopping.exception(), asyncio.CancelledError):
        if consumer._fetcher is not None:
            await consumer._fetcher.close()
        await consumer._client.close()
        return
    stopping.result()
