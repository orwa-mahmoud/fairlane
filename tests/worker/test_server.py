"""A worker takes the size of its server and stops new jobs while its memory is really full."""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from fairlane import Client, JobContext, JobRegistry, Resources, WaitReason, Worker
from fairlane.bootstrap import server
from fairlane.cli.output import load_text
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.server.size import MEBIBYTE, ServerMemory
from fairlane.sdk.documents import worker_document
from support.jobs import Message
from support.workers import eventually, own, running, until

AUTO: dict[str, Any] = {"jobs_at_once": None, "cpu_millicores": "auto", "memory_mib": "auto"}
NUMBERS: dict[str, Any] = {"jobs_at_once": None, "cpu_millicores": 4000, "memory_mib": 4000}


class Memory:
    """The memory of a server, as the test sets it."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.used_mib: int | None = 100
        self.reads = 0
        found = ServerMemory(4096, self._read)
        monkeypatch.setattr(server, "server_memory", lambda: found)
        monkeypatch.setattr(server, "server_cpu_millicores", lambda: 2000)

    def _read(self) -> int:
        self.reads += 1
        if self.used_mib is None:
            raise OSError("no such file")
        return self.used_mib * MEBIBYTE


@pytest.fixture
def memory(monkeypatch: pytest.MonkeyPatch) -> Memory:
    return Memory(monkeypatch)


class Hall:
    """Jobs that say 5 MiB, and stay until the test lets them go."""

    def __init__(self) -> None:
        self.jobs = JobRegistry()
        self.inside: list[str] = []
        self.leave = asyncio.Event()
        self.job = self.jobs.job("work", Message, cpu_millicores=100, memory_mib=5)(self._stay)

    async def _stay(self, context: JobContext, payload: Message) -> None:
        self.inside.append(payload.text)
        await self.leave.wait()

    async def add(self, client: Client, name: str) -> str:
        return (await client.enqueue(self.job, Message(name), tenant="acme")).job_id


@asynccontextmanager
async def reporting(client: Client, hall: Hall, **changes: Any) -> AsyncIterator[Worker]:
    async with running(
        client, hall.jobs, poll_seconds=0.02, report_seconds=0.05, **(NUMBERS | changes)
    ) as worker:
        yield worker


async def test_worker_finds_the_size_of_its_server(
    client: Client, memory: Memory, caplog: pytest.LogCaptureFixture
) -> None:
    hall = Hall()
    with caplog.at_level(logging.INFO, "fairlane.worker"):
        async with running(client, hall.jobs, **AUTO) as worker:
            assert worker.capacity.total == Resources(cpu_millicores=2000, memory_mib=4096)
    assert any("2000 millicores and 4096 MiB" in line for line in caplog.messages)


async def test_new_jobs_wait_until_memory_is_free_again(client: Client, memory: Memory) -> None:
    hall = Hall()
    await hall.add(client, "first")
    async with reporting(client, hall, pause_above_memory="60%"):
        await eventually(lambda: hall.inside == ["first"])
        memory.used_mib = 2458  # Just above 60% of 4096.
        waiting = await hall.add(client, "second")

        async def says_why() -> bool:
            explanation = await client.explain(waiting, tenant="acme")
            return explanation.reason is WaitReason.MEMORY_IN_USE

        await until(says_why)
        (stored,) = await client.workers()
        assert "more than 60% of the memory is in use" in load_text(stored.report)
        assert worker_document(stored)["memory_in_use"] == {
            "used_mib": 2458,
            "total_mib": 4096,
            "pause_above": 60,
            "paused": True,
        }
        await asyncio.sleep(0.1)
        assert hall.inside == ["first"]
        memory.used_mib = 2457
        await eventually(lambda: hall.inside == ["first", "second"])
        hall.leave.set()


async def test_worker_that_loses_sight_of_the_memory_starts_nothing(
    client: Client, memory: Memory, caplog: pytest.LogCaptureFixture
) -> None:
    hall = Hall()
    async with reporting(client, hall, pause_above_memory="90%"):
        memory.used_mib = None
        await hall.add(client, "first")
        await eventually(lambda: any("cannot read the memory" in m for m in caplog.messages))
        await asyncio.sleep(0.1)
        assert hall.inside == []
        memory.used_mib = 100
        await eventually(lambda: hall.inside == ["first"])
        hall.leave.set()
    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert record.exc_info is not None


async def test_memory_in_use_is_read_only_when_asked(client: Client, memory: Memory) -> None:
    hall = Hall()
    hall.leave.set()
    await hall.add(client, "first")
    async with running(client, hall.jobs, **AUTO):
        await eventually(lambda: hall.inside == ["first"])
    assert memory.reads == 0


async def test_worker_does_not_guess_what_it_cannot_read(
    client: Client, memory: Memory, monkeypatch: pytest.MonkeyPatch
) -> None:
    hall = Hall()
    memory.used_mib = None
    with pytest.raises(ConfigurationError, match="memory in use cannot be read"):
        Worker(client, hall.jobs, settings=own(client, **NUMBERS, pause_above_memory="85%"))

    def unreadable() -> int:
        raise OSError("no such file")

    monkeypatch.setattr(server, "server_cpu_millicores", unreadable)
    with pytest.raises(ConfigurationError, match="Set cpu_millicores to a number"):
        Worker(client, hall.jobs, settings=own(client, **AUTO))
    Worker(client, hall.jobs, settings=own(client, **NUMBERS))


async def test_second_worker_that_takes_the_whole_server_is_refused(
    client: Client, memory: Memory
) -> None:
    hall = Hall()
    async with running(client, hall.jobs, **AUTO):
        await asyncio.sleep(0)  # Lets the first one begin.
        with pytest.raises(ConfigurationError, match="each would take the whole server"):
            await Worker(client, hall.jobs, settings=own(client, **AUTO)).run()
        async with running(client, hall.jobs, **NUMBERS):
            pass
    async with running(client, hall.jobs, **AUTO):
        pass
