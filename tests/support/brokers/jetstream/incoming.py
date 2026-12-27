"""A stream of its own on a NATS server."""

from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager, suppress
from typing import override
from urllib.parse import urlparse, urlunparse
from uuid import uuid4

import nats
from nats.aio.client import Client
from nats.js import api
from nats.js.errors import NotFoundError

from fairlane.brokers import JetStreamConsumer, Nats
from support.brokers import QueueUnderTest
from support.proxy import Proxy, proxy_to


class JetStreamQueue(QueueUnderTest):
    """One memory stream and its durable pull consumer, reached through a proxy."""

    def __init__(
        self,
        url: str,
        proxy: Proxy,
        stream: str,
        consumer: str,
        prefix: str,
    ) -> None:
        self.url = url
        self.proxy = proxy
        self.stream = stream
        self.consumer = consumer
        self.prefix = prefix
        self.queue: JetStreamConsumer = JetStreamConsumer(
            server=Nats(servers=[_through(url, proxy.port)]),
            stream=stream,
            name=consumer,
            create_for=[prefix, f"{prefix}.>"],
        )

    @override
    async def put(self, body: bytes, *, order: str | None = None) -> None:
        await self.publish(body, order=order)

    async def publish(
        self,
        body: bytes,
        *,
        order: str | None = None,
        headers: Mapping[str, str] | None = None,
        subject: str | None = None,
    ) -> None:
        async with connected(self.url) as client:
            target = subject or (self.prefix if order is None else f"{self.prefix}.{order}")
            await client.jetstream().publish(target, body, headers=dict(headers or {}))

    async def notify(self, subject: str, body: bytes) -> None:
        """Send a core NATS message on a subject that no stream stores."""
        async with connected(self.url) as client:
            await client.publish(subject, body)
            await client.flush()

    @override
    async def unconfirmed(self) -> int:
        async with connected(self.url) as client:
            jetstream = client.jetstream()
            try:
                info = await jetstream.consumer_info(self.stream, self.consumer)
            except NotFoundError:
                found = await jetstream.stream_info(self.stream)
                return found.state.messages
            return (info.num_pending or 0) + (info.num_ack_pending or 0)

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self.proxy.cut()
        try:
            yield
        finally:
            self.proxy.restore()


@asynccontextmanager
async def connected(url: str) -> AsyncIterator[Client]:
    """Open a NATS connection for the length of a block, then close it."""
    client = await nats.connect(url, allow_reconnect=False)
    try:
        yield client
    finally:
        await client.close()


def _through(url: str, port: int) -> str:
    parsed = urlparse(url)
    auth = ""
    if parsed.username is not None:
        password = "" if parsed.password is None else f":{parsed.password}"
        auth = f"{parsed.username}{password}@"
    return urlunparse(parsed._replace(netloc=f"{auth}127.0.0.1:{port}"))


def _direct(url: str) -> tuple[str, int]:
    parsed = urlparse(url)
    return parsed.hostname or "127.0.0.1", parsed.port or 4222


@asynccontextmanager
async def opened(url: str) -> AsyncIterator[JetStreamQueue]:
    host, port = _direct(url)
    token = uuid4().hex
    stream = f"S{token}"
    consumer = f"C{token}"
    prefix = f"s{token}"
    async with connected(url) as client:
        jetstream = client.jetstream()
        await jetstream.add_stream(
            name=stream,
            subjects=[prefix, f"{prefix}.>"],
            storage=api.StorageType.MEMORY,
        )
        await jetstream.add_consumer(
            stream,
            config=api.ConsumerConfig(
                name=consumer,
                durable_name=consumer,
                ack_policy=api.AckPolicy.EXPLICIT,
                deliver_policy=api.DeliverPolicy.ALL,
                filter_subjects=[prefix, f"{prefix}.>"],
            ),
        )
        try:
            async with proxy_to(host, port) as proxy:
                yield JetStreamQueue(url, proxy, stream, consumer, prefix)
        finally:
            with suppress(NotFoundError):
                await jetstream.delete_stream(stream)
