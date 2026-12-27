"""A queue of its own on the SQS simulator."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, override
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from fairlane.brokers import Sqs, SqsQueue
from fairlane.infrastructure.brokers.sqs.connection import connect
from support.brokers import QueueUnderTest
from support.brokers.sqs.server import REGION, create_queue, credentials, delete_queue
from support.proxy import Proxy, proxy_to


class _Queue(QueueUnderTest):
    def __init__(
        self,
        service: Sqs,
        url: str,
        real: SqsQueue,
        client: Any,
        proxy: Proxy,
    ) -> None:
        self.queue = SqsQueue(service=service, url=url)
        self._real = real
        self._client = client
        self._proxy = proxy

    @override
    async def put(self, body: bytes, *, order: str | None = None) -> None:
        params: dict[str, object] = {
            "QueueUrl": self._real.url,
            "MessageBody": body.decode(),
        }
        if self._real.is_fifo:
            params["MessageGroupId"] = order or "none"
            params["MessageDeduplicationId"] = uuid4().hex
        await self._client.send_message(**params)

    @override
    async def unconfirmed(self) -> int:
        answer = await self._client.get_queue_attributes(
            QueueUrl=self._real.url,
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
            ],
        )
        attributes = answer["Attributes"]
        waiting = int(attributes["ApproximateNumberOfMessages"])
        lent = int(attributes["ApproximateNumberOfMessagesNotVisible"])
        return waiting + lent

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._proxy.cut()
        try:
            yield
        finally:
            self._proxy.restore()


@asynccontextmanager
async def opened(url: str, *, fifo: bool = True) -> AsyncIterator[QueueUnderTest]:
    """Create a queue, point the bridge at a proxy, and remove the queue afterwards."""
    parts = urlsplit(url)
    host = parts.hostname or "127.0.0.1"
    port = parts.port or 80
    with credentials():
        queue_url = await create_queue(url, fifo=fifo)
        real = SqsQueue(service=Sqs(region=REGION, endpoint=url), url=queue_url)
        try:
            async with (
                connect(Sqs(region=REGION, endpoint=url)) as client,
                proxy_to(host, port) as proxy,
            ):
                proxied = _through(url, proxy.port)
                seen = _through(real.url, proxy.port)
                service = Sqs(region=REGION, endpoint=proxied)
                yield _Queue(service, seen, real, client, proxy)
        finally:
            await delete_queue(url, real.url)


def _through(url: str, port: int) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, f"127.0.0.1:{port}", parts.path, parts.query, parts.fragment))
