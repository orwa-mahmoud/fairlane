"""The Kafka cluster under test: connections through a proxy, and topics of one test."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import AbstractContextManager, asynccontextmanager
from typing import Any, Final
from unittest.mock import patch

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.client import create_conn as open_connection
from aiokafka.errors import for_code

PARTITIONS = 3
REQUEST_MILLISECONDS = 10_000
_COORDINATOR_APIS: Final = frozenset({8, 9, 11, 12, 13, 14})
"""Offset commit and fetch, join, heartbeat, leave and sync: the group coordinator's requests."""
_LARGEST_FRAME: Final = 16 * 1024 * 1024


class KafkaProxy:
    """A TCP relay that can cut Fairlane off from Kafka, or only from the group coordinator."""

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._open: set[asyncio.StreamWriter] = set()
        self._coordinator: set[asyncio.StreamWriter] = set()
        self._reachable = True
        self._coordinator_reachable = True
        self.port = 0

    def cut(self) -> None:
        """Drop every connection and refuse new ones."""
        self._reachable = False
        self._close(self._open)

    def restore(self) -> None:
        self._reachable = True

    def cut_coordinator(self) -> None:
        """Drop connections to the group coordinator and refuse new ones of that kind."""
        self._coordinator_reachable = False
        self._close(self._coordinator)

    def restore_coordinator(self) -> None:
        self._coordinator_reachable = True

    async def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not self._reachable:
            writer.close()
            return
        try:
            far_reader, far_writer = await asyncio.open_connection(*self._target)
        except OSError:
            writer.close()
            return
        self._open |= {writer, far_writer}
        try:
            await asyncio.gather(
                self._forward_requests(reader, far_writer, writer),
                _relay(far_reader, writer),
                return_exceptions=True,
            )
        finally:
            self._open -= {writer, far_writer}
            self._coordinator -= {writer, far_writer}

    def _close(self, writers: set[asyncio.StreamWriter]) -> None:
        for writer in list(writers):
            writer.close()

    async def _forward_requests(
        self,
        reader: asyncio.StreamReader,
        far_writer: asyncio.StreamWriter,
        writer: asyncio.StreamWriter,
    ) -> None:
        coordinator = False
        try:
            while True:
                frame = await _read_frame(reader)
                if frame is None:
                    return
                if _api_key(frame) in _COORDINATOR_APIS:
                    coordinator = True
                    self._coordinator |= {writer, far_writer}
                if coordinator and not self._coordinator_reachable:
                    return
                if not self._reachable:
                    return
                far_writer.write(frame)
                await far_writer.drain()
        finally:
            writer.close()
            far_writer.close()


async def _read_frame(reader: asyncio.StreamReader) -> bytes | None:
    try:
        header = await reader.readexactly(4)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    size = int.from_bytes(header, "big")
    if size < 8 or size > _LARGEST_FRAME:
        return None
    try:
        payload = await reader.readexactly(size)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None
    return header + payload


def _api_key(frame: bytes) -> int:
    return int.from_bytes(frame[4:6], "big")


async def _relay(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


def address(url: str) -> tuple[str, int]:
    """Return the host and port of a Kafka URL of the form ``host:port``."""
    host, _, port = url.rpartition(":")
    return host, int(port)


def through_proxy(proxy: KafkaProxy, host: str, port: int) -> AbstractContextManager[Any]:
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
async def proxied(url: str) -> AsyncIterator[tuple[KafkaProxy, list[str]]]:
    """Stand a proxy in front of the cluster and send advertised connections through it."""
    host, port = address(url)
    proxy = KafkaProxy(host, port)
    server = await asyncio.start_server(proxy.accept, "127.0.0.1", 0)
    proxy.port = server.sockets[0].getsockname()[1]
    try:
        with through_proxy(proxy, host, port):
            yield proxy, [f"127.0.0.1:{proxy.port}"]
    finally:
        proxy.cut()
        server.close()
        await server.wait_closed()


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
