"""A queue of its own on the SQS simulator, with credentials the simulator accepts."""

import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any
from uuid import uuid4

import pytest

from fairlane.brokers import Sqs
from fairlane.infrastructure.brokers.sqs import connection
from fairlane.infrastructure.brokers.sqs.connection import connect

REGION = "us-east-1"
CREDENTIALS = {
    "AWS_ACCESS_KEY_ID": "fairlane",
    "AWS_SECRET_ACCESS_KEY": "fairlane",
    "AWS_DEFAULT_REGION": REGION,
}


@contextmanager
def credentials() -> Iterator[None]:
    previous = {name: os.environ.get(name) for name in CREDENTIALS}
    os.environ.update(CREDENTIALS)
    try:
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


async def create_queue(endpoint: str, *, fifo: bool) -> str:
    name = f"fairlane-{uuid4().hex}"
    attributes: dict[str, str] = {}
    if fifo:
        name = f"{name}.fifo"
        attributes = {"FifoQueue": "true", "ContentBasedDeduplication": "false"}
    async with connect(Sqs(region=REGION, endpoint=endpoint)) as client:
        created = await client.create_queue(QueueName=name, Attributes=attributes)
        return str(created["QueueUrl"])


async def delete_queue(endpoint: str, queue_url: str) -> None:
    with credentials():
        async with connect(Sqs(region=REGION, endpoint=endpoint)) as client:
            await client.delete_queue(QueueUrl=queue_url)


def answering(
    monkeypatch: pytest.MonkeyPatch, request: str, answer: Callable[..., Awaitable[Any]]
) -> None:
    """Let ``answer(send, **asked)`` answer one kind of request of Fairlane's clients."""

    @asynccontextmanager
    async def answered(service: Sqs) -> AsyncIterator[Any]:
        async with connect(service) as client:
            send = getattr(client, request)
            setattr(client, request, lambda **asked: answer(send, **asked))
            yield client

    monkeypatch.setattr(connection, "connect", answered)
