"""A NATS server under test: connect, reach it through a proxy, keep a stream."""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager, suppress
from typing import Any
from urllib.parse import urlparse, urlunparse

import nats
from nats.aio.client import Client
from nats.js import api
from nats.js.errors import NotFoundError

from fairlane.brokers import Nats


@asynccontextmanager
async def connected(url: str) -> AsyncIterator[Client]:
    """Open a NATS connection for the length of a block, then close it."""
    client = await nats.connect(url, allow_reconnect=False)
    try:
        yield client
    finally:
        await client.close()


def host_and_port(url: str) -> tuple[str, int]:
    parsed = urlparse(url)
    return parsed.hostname or "127.0.0.1", parsed.port or 4222


def through(url: str, port: int) -> str:
    """Return the same server URL, reached at a proxy on this machine."""
    parsed = urlparse(url)
    auth = ""
    if parsed.username is not None:
        password = "" if parsed.password is None else f":{parsed.password}"
        auth = f"{parsed.username}{password}@"
    return urlunparse(parsed._replace(netloc=f"{auth}127.0.0.1:{port}"))


def settings(url: str) -> Nats:
    parsed = urlparse(url)
    return Nats(servers=[url], user=parsed.username, password=parsed.password)


async def add_stream(
    client: Client,
    name: str,
    subjects: Sequence[str],
    **config: Any,
) -> None:
    storage = config.pop("storage", api.StorageType.MEMORY)
    await client.jetstream().add_stream(
        name=name, subjects=list(subjects), storage=storage, **config
    )


async def delete_stream(client: Client, name: str) -> None:
    with suppress(NotFoundError):
        await client.jetstream().delete_stream(name)


async def bodies(client: Client, stream: str) -> list[bytes]:
    """Return the bodies still stored in ``stream``, in sequence order."""
    manager = client.jsm()
    info = await manager.stream_info(stream)
    if info.state.messages == 0:
        return []
    found: list[bytes] = []
    for sequence in range(info.state.first_seq, info.state.last_seq + 1):
        try:
            message = await manager.get_msg(stream, seq=sequence)
        except NotFoundError:
            continue
        if message.data is not None:
            found.append(message.data)
    return found


async def message_count(client: Client, stream: str) -> int:
    info = await client.jetstream().stream_info(stream)
    return int(info.state.messages)
