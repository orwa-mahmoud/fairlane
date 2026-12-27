"""A queue of its own on the SQS simulator."""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, override
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from fairlane.brokers import Sqs, SqsQueue
from fairlane.infrastructure.brokers.sqs.connection import connect
from support.brokers import QueueUnderTest
from support.proxy import Proxy, proxy_to

REGION = "us-east-1"
CREDENTIALS = {
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": REGION,
}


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
    previous = {name: os.environ.get(name) for name in CREDENTIALS}
    os.environ.update(CREDENTIALS)
    parts = urlsplit(url)
    host = parts.hostname or "127.0.0.1"
    port = parts.port or 80
    name = f"fairlane-{uuid4().hex}"
    if fifo:
        name += ".fifo"
    try:
        async with connect(Sqs(region=REGION, endpoint=url)) as client:
            attributes = {"FifoQueue": "true"} if fifo else {}
            created = await client.create_queue(QueueName=name, Attributes=attributes)
            real = SqsQueue(service=Sqs(region=REGION, endpoint=url), url=created["QueueUrl"])
            try:
                async with proxy_to(host, port) as proxy:
                    proxied = _through(url, proxy.port)
                    queue_url = _through(real.url, proxy.port)
                    service = Sqs(region=REGION, endpoint=proxied)
                    yield _Queue(service, queue_url, real, client, proxy)
            finally:
                await client.delete_queue(QueueUrl=real.url)
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _through(url: str, port: int) -> str:
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, f"127.0.0.1:{port}", parts.path, parts.query, parts.fragment))
