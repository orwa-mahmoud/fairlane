"""What remains after a worker process is killed."""

import asyncio
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
import pytest_asyncio

from fairlane import Client, JobEvent, JobState, Resolution
from support.databases import Database
from support.worker_process import SETTINGS, Task, effects, jobs, repeatable, send_once
from support.workers import DEADLINE_SECONDS, eventually, finished, running

TESTS = Path(__file__).parents[1]


@asynccontextmanager
async def worker_process(url: str) -> AsyncIterator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "support.worker_process", url, cwd=TESTS
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    async with Client.connect(database.url, settings=SETTINGS) as connected:
        await connected.migrate()
        yield connected


@pytest.fixture
def effects_file(tmp_path: Path) -> str:
    path = tmp_path / "effects"
    path.touch()
    return str(path)


async def test_killed_worker_is_replaced_after_its_lease(
    client: Client, database: Database, effects_file: str
) -> None:
    submitted = await client.enqueue(repeatable, Task(effects_file, hang=True), tenant="acme")
    async with worker_process(database.url) as process:
        await eventually(lambda: len(effects(effects_file)) == 1)
        process.kill()
        await process.wait()
    async with running(client, jobs) as replacement:
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts, job.outcome.result) == (JobState.SUCCEEDED, 2, "2")
    lost, done = await client.history(job.id, tenant="acme")
    assert (lost.event, done.event) == (JobEvent.LEASE_LOST, JobEvent.SUCCEEDED)
    assert lost.actor != replacement.name == done.actor
    # The downstream key is the same in both attempts, so the other side can recognise it.
    assert effects(effects_file) == [f"{job.id}:work attempt 1", f"{job.id}:work attempt 2"]


@pytest.mark.parametrize(("resolution", "sent"), [(Resolution.CONTINUE, 1), (Resolution.REPEAT, 2)])
async def test_crash_during_a_send_waits_for_an_operator(
    client: Client, database: Database, effects_file: str, resolution: Resolution, sent: int
) -> None:
    submitted = await client.enqueue(send_once, Task(effects_file, hang=True), tenant="acme")
    async with worker_process(database.url) as process:
        await eventually(lambda: len(effects(effects_file)) == 1)
        process.kill()
        await process.wait()
    async with running(client, jobs):
        uncertain = await finished(client, submitted.job_id)
        assert uncertain.state is JobState.UNCERTAIN
        assert effects(effects_file) == ["sent"]
        await client.resolve(uncertain, resolution, actor="orla", reason="asked the provider")
        async with asyncio.timeout(DEADLINE_SECONDS):
            job = await finished(client, submitted.job_id)
    assert job.state is JobState.SUCCEEDED
    assert effects(effects_file) == ["sent"] * sent
    events = [entry.event for entry in await client.history(job.id, tenant="acme")]
    assert events == [JobEvent.LEASE_LOST, JobEvent.RESOLVED, JobEvent.SUCCEEDED]
