"""Redis is optional: absent, disabled or unreachable, jobs still run."""

import asyncio
import logging
import socket
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest

from fairlane import Client, JobState, Settings
from fairlane.bootstrap import backends
from fairlane.errors import MissingDriverError
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import eventually, finished, running

CONFIRMED = b"*3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n:1\r\n"
FORBIDDEN = b"-NOPERM this user has no permissions to access the channel\r\n"


def test_missing_client_names_its_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backends, "find_spec", lambda _module: None)
    with pytest.raises(MissingDriverError, match=r"fairlane\[redis\]"):
        Client.connect("sqlite:///jobs.sqlite3", redis_url="redis://localhost")


def test_redis_is_not_imported_unless_selected() -> None:
    program = (
        "import sys; from fairlane import Client; Client.connect('sqlite:///jobs.sqlite3');"
        "print('redis' in sys.modules)"
    )
    result = subprocess.run(
        [sys.executable, "-c", program], capture_output=True, text=True, check=True
    )
    assert result.stdout.strip() == "False"


async def test_unreachable_redis_neither_fails_nor_delays_a_submission(
    database: Database, caplog: pytest.LogCaptureFixture
) -> None:
    pytest.importorskip("redis")
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))  # Bound but not listening, so connections are refused.
        url = f"redis://:hidden-password@127.0.0.1:{reserved.getsockname()[1]}/0"
        async with Client.connect(
            database.url, redis_url=url, settings=Settings(poll_seconds=0.05)
        ) as client:
            await client.migrate()
            async with running(client, registry), asyncio.timeout(10):
                for _ in range(5):
                    submitted = await client.enqueue(reply, Message("payload-4711"), tenant="acme")
                    job = await finished(client, submitted.job_id)
                    assert job.state is JobState.SUCCEEDED
                transport = client.transport
                assert transport is not None
                await eventually(lambda: transport.degraded)
    messages = [record.getMessage() for record in caplog.records if "Redis" in record.message]
    assert messages == ["Redis wake-ups are unavailable. Workers rely on polling."]
    assert "payload-4711" not in caplog.text
    assert "hidden-password" not in caplog.text


@asynccontextmanager
async def redis_that_answers(subscribe: bytes) -> AsyncIterator[str]:
    """Serve a Redis that answers a subscription like this, takes the rest, and ignores a ping."""

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        answers = {b"SUBSCRIBE": subscribe, b"PUBLISH": b":0\r\n", b"PING": b""}
        while size := await reader.readline():
            words = []
            for _ in range(int(size[1:])):
                length = int((await reader.readline())[1:])
                words.append((await reader.readexactly(length + 2))[:-2])
            writer.write(answers.get(words[0].upper(), b"+OK\r\n"))
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    async with server:
        yield f"redis://127.0.0.1:{server.sockets[0].getsockname()[1]}/0?protocol=2"


async def test_user_who_may_not_subscribe_is_reported_once(
    database: Database, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """New users of Redis may use no channel until somebody allows it."""
    wakeups = pytest.importorskip("fairlane.infrastructure.wakeup.redis")
    monkeypatch.setattr(wakeups, "LONGEST_RECONNECT_SECONDS", 0.1)
    caplog.set_level(logging.INFO, logger="fairlane.wakeup")
    async with (
        redis_that_answers(FORBIDDEN) as url,
        Client.connect(database.url, redis_url=url) as client,
    ):
        await client.migrate()
        transport = client.transport
        assert transport is not None
        async with running(client, registry):
            await eventually(lambda: transport.degraded)
            for _ in range(10):
                client.wake()
                await asyncio.sleep(0.05)
            assert transport.degraded
    assert [record.getMessage() for record in caplog.records if "Redis" in record.message] == [
        "Redis wake-ups are unavailable. Workers rely on polling."
    ]


async def test_redis_that_falls_silent_is_noticed(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A server that vanishes from the network closes no connection."""
    wakeups = pytest.importorskip("fairlane.infrastructure.wakeup.redis")
    monkeypatch.setattr(wakeups, "CHECK_SECONDS", 0.05)
    async with (
        redis_that_answers(CONFIRMED) as url,
        Client.connect(database.url, redis_url=url) as client,
    ):
        await client.migrate()
        transport = client.transport
        assert transport is not None
        async with running(client, registry):
            await eventually(lambda: transport.degraded)
