"""The events that one SQS queue was sent."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, override
from urllib.parse import urlparse

from fairlane.brokers import Sqs, SqsQueue
from fairlane.infrastructure.brokers.sqs.connection import connect
from support.brokers import DestinationUnderTest
from support.brokers.sqs.server import REGION, create_queue, credentials, delete_queue
from support.proxy import proxy_to


class Destination(DestinationUnderTest):
    """A queue that belongs to one test."""

    destination: SqsQueue

    def __init__(self, endpoint: str, queue_url: str, direct: str, proxy: Any) -> None:
        self.destination = SqsQueue(service=Sqs(region=REGION, endpoint=endpoint), url=queue_url)
        self._direct = direct
        self._queue_url = queue_url
        self._proxy = proxy

    @override
    async def arrived(self) -> list[bytes]:
        bodies: list[bytes] = []
        async with connect(Sqs(region=REGION, endpoint=self._direct)) as client:
            while True:
                answer = await client.receive_message(
                    QueueUrl=self._queue_url,
                    MaxNumberOfMessages=10,
                    WaitTimeSeconds=0,
                    MessageAttributeNames=["All"],
                    AttributeNames=["All"],
                )
                messages = answer.get("Messages") or []
                if not messages:
                    return bodies
                for message in messages:
                    bodies.append(message["Body"].encode())
                    await client.delete_message(
                        QueueUrl=self._queue_url, ReceiptHandle=message["ReceiptHandle"]
                    )

    @override
    @asynccontextmanager
    async def unreachable(self) -> AsyncIterator[None]:
        self._proxy.cut()
        try:
            yield
        finally:
            self._proxy.restore()


@asynccontextmanager
async def opened(url: str, *, fifo: bool = True) -> AsyncIterator[Destination]:
    parsed = urlparse(url)
    if parsed.hostname is None or parsed.port is None:
        raise RuntimeError("The SQS tests need an HTTP URL of the simulator.")
    with credentials():
        async with proxy_to(parsed.hostname, parsed.port) as proxy:
            endpoint = f"http://127.0.0.1:{proxy.port}"
            queue_url = await create_queue(url, fifo=fifo)
            try:
                yield Destination(endpoint, queue_url, url, proxy)
            finally:
                await delete_queue(url, queue_url)
