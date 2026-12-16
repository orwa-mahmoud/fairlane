"""Redis is optional: absent, disabled or unreachable, jobs still run."""

import asyncio
import socket
import subprocess
import sys

import pytest

from fairlane import Client, JobState, Settings
from fairlane.bootstrap import backends
from fairlane.errors import MissingDriverError
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import eventually, finished, running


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
