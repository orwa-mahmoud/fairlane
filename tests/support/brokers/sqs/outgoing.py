"""The events that one SQS queue was sent."""

import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any, override
from urllib.parse import urlparse
from uuid import uuid4

from fairlane.brokers import Sqs, SqsQueue
from fairlane.infrastructure.brokers.sqs.connection import connect
from support.brokers import DestinationUnderTest
from support.proxy import proxy_to

_REGION = "us-east-1"
_CREDENTIALS = {
    "AWS_ACCESS_KEY_ID": "fairlane",
    "AWS_SECRET_ACCESS_KEY": "fairlane",
    "AWS_DEFAULT_REGION": _REGION,
}


class _Destination(DestinationUnderTest):
    def __init__(self, endpoint: str, queue_url: str, direct: str, proxy: Any) -> None:
        self.destination = SqsQueue(service=Sqs(region=_REGION, endpoint=endpoint), url=queue_url)
        self._direct = direct
        self._queue_url = queue_url
        self._proxy = proxy

    @override
    async def arrived(self) -> list[bytes]:
        bodies: list[bytes] = []
        async with connect(Sqs(region=_REGION, endpoint=self._direct)) as client:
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
async def opened(url: str) -> AsyncIterator[DestinationUnderTest]:
    parsed = urlparse(url)
    if parsed.hostname is None or parsed.port is None:
        raise RuntimeError("The SQS tests need an HTTP URL of the simulator.")
    with _credentials():
        async with proxy_to(parsed.hostname, parsed.port) as proxy:
            endpoint = f"http://127.0.0.1:{proxy.port}"
            queue_url = await _queue(url, fifo=True)
            try:
                yield _Destination(endpoint, queue_url, url, proxy)
            finally:
                await _delete(url, queue_url)


@asynccontextmanager
async def opened_standard(url: str) -> AsyncIterator[DestinationUnderTest]:
    """A standard queue of its own, for what FIFO does not decide."""
    with _credentials():
        queue_url = await _queue(url, fifo=False)
        try:
            yield _Destination(url, queue_url, url, _Open())
        finally:
            await _delete(url, queue_url)


class _Open:
    def cut(self) -> None: ...

    def restore(self) -> None: ...


@contextmanager
def _credentials() -> Iterator[None]:
    previous = {name: os.environ.get(name) for name in _CREDENTIALS}
    os.environ.update(_CREDENTIALS)
    try:
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


async def _queue(endpoint: str, *, fifo: bool) -> str:
    name = f"fairlane-{uuid4().hex}"
    attributes = {"FifoQueue": "true", "ContentBasedDeduplication": "false"} if fifo else {}
    if fifo:
        name = f"{name}.fifo"
    async with connect(Sqs(region=_REGION, endpoint=endpoint)) as client:
        created = await client.create_queue(QueueName=name, Attributes=attributes)
        return str(created["QueueUrl"])


async def _delete(endpoint: str, queue_url: str) -> None:
    async with connect(Sqs(region=_REGION, endpoint=endpoint)) as client:
        await client.delete_queue(QueueUrl=queue_url)
