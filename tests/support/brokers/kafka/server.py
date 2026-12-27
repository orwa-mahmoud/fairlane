"""The Kafka cluster under test: connections through a proxy, and topics of one test."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import AbstractContextManager, asynccontextmanager
from typing import Any
from unittest.mock import patch

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.client import create_conn as open_connection
from aiokafka.errors import for_code

from support.proxy import Proxy, proxy_to

PARTITIONS = 3
REQUEST_MILLISECONDS = 10_000


def address(url: str) -> tuple[str, int]:
    """Return the host and port of a Kafka URL of the form ``host:port``."""
    host, _, port = url.rpartition(":")
    return host, int(port)


def through_proxy(proxy: Proxy, host: str, port: int) -> AbstractContextManager[Any]:
    """Send Fairlane's connections through the proxy, also to the address that Kafka advertises.

    Clients of the test itself reach Kafka directly, so they still work while Fairlane is cut off.
    """
    advertised = {(host, port), ("localhost", port), ("127.0.0.1", port)}

    async def create_conn(target: str, number: int, **options: Any) -> Any:
        if options.get("client_id") == "fairlane" and (target, int(number)) in advertised:
            target, number = "127.0.0.1", proxy.port
        return await open_connection(target, number, **options)

    return patch("aiokafka.client.create_conn", create_conn)


@asynccontextmanager
async def proxied(url: str) -> AsyncIterator[tuple[Proxy, list[str]]]:
    """Stand a proxy in front of the cluster and send advertised connections through it."""
    host, port = address(url)
    async with proxy_to(host, port) as proxy:
        with through_proxy(proxy, host, port):
            yield proxy, [f"127.0.0.1:{proxy.port}"]


async def create_topic(url: str, name: str, *, max_message_bytes: int | None = None) -> None:
    """Create a topic of this test and wait until Kafka lists its partitions."""
    configs = {} if max_message_bytes is None else {"max.message.bytes": str(max_message_bytes)}
    admin = AIOKafkaAdminClient(bootstrap_servers=url, request_timeout_ms=REQUEST_MILLISECONDS)
    await admin.start()
    try:
        topic = NewTopic(name, PARTITIONS, 1, topic_configs=configs)
        _raise_topic_error(await admin.create_topics([topic]))
        await _wait_for_topic(admin, name)
    finally:
        await admin.close()


async def delete_topic(url: str, name: str) -> None:
    """Delete exactly the topic this test created."""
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
