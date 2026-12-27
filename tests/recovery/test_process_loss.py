"""What remains after a worker process is killed."""

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from fairlane import Client, ErrorCode, JobEvent, JobState, Metrics, Resolution, Settings
from fairlane.domain.events import JobLost, Observer, WorkerEvent
from fairlane.domain.jobs.registration import JobDefinition
from support.databases import Database
from support.processes import worker_process
from support.worker_process import (
    SETTINGS,
    Task,
    effects,
    jobs,
    only_once,
    repeatable,
    send_once,
)
from support.workers import DEADLINE_SECONDS, eventually, finished, running

ORDINARY_LEASE = Settings().lease_seconds
"""For the worker that takes over. A slow disk must not make it lose the job as well."""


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
    async with running(client, jobs, lease_seconds=ORDINARY_LEASE) as replacement:
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts, job.outcome.result) == (JobState.SUCCEEDED, 2, "2")
    lost, done = await client.history(job.id, tenant="acme")
    assert (lost.event, done.event) == (JobEvent.LEASE_LOST, JobEvent.SUCCEEDED)
    assert lost.actor != replacement.name == done.actor
    # The downstream key is the same in both attempts, so the other side can recognise it.
    assert effects(effects_file) == [f"{job.id}:work attempt 1", f"{job.id}:work attempt 2"]


@pytest.mark.parametrize(
    ("definition", "state", "told"),
    [
        (only_once, JobState.FAILED, "failed for good"),
        (send_once, JobState.UNCERTAIN, "is uncertain"),
        (repeatable, JobState.SUCCEEDED, None),
    ],
)
async def test_job_that_ends_with_its_worker_is_reported_once(
    client: Client,
    database: Database,
    effects_file: str,
    caplog: pytest.LogCaptureFixture,
    *,
    definition: JobDefinition[Task, int],
    state: JobState,
    told: str | None,
) -> None:
    metrics = Metrics()
    events: list[JobLost] = []

    async def note(event: WorkerEvent) -> None:
        if isinstance(event, JobLost):
            events.append(event)

    submitted = await client.enqueue(definition, Task(effects_file, hang=True), tenant="acme")
    async with worker_process(database.url) as process:
        await eventually(lambda: len(effects(effects_file)) == 1)
        process.kill()
        await process.wait()
    observers: list[Observer] = [note, metrics]
    async with (
        running(client, jobs, observers=observers, lease_seconds=ORDINARY_LEASE),
        running(client, jobs, observers=observers, lease_seconds=ORDINARY_LEASE),
    ):
        job = await finished(client, submitted.job_id)
    assert job.state is state
    code = {
        JobState.FAILED: ErrorCode.WORKER_LOST,
        JobState.UNCERTAIN: ErrorCode.UNKNOWN_OUTCOME,
    }.get(state)
    assert job.outcome.error_code == code
    lines = [r.getMessage() for r in caplog.records if "its worker is gone" in r.getMessage()]
    kind = definition.options.kind
    counted = f'fairlane_lost_jobs_total{{kind="{kind}",lane="standard",outcome="{state.value}"}}'
    if told is None:
        assert (lines, events) == ([], [])
        assert "fairlane_lost_jobs_total{" not in metrics.prometheus()
        return
    (line,) = lines
    assert f"Job {job.id} of kind {kind} {told}" in line
    assert line.endswith("Attempts: 1")
    (event,) = events
    assert (event.job.job_id, event.job.kind, event.job.attempt) == (job.id, kind, 1)
    assert event.outcome.value == state.value
    assert f"{counted} 1.0" in metrics.prometheus()


@pytest.mark.parametrize(("resolution", "sent"), [(Resolution.CONTINUE, 1), (Resolution.REPEAT, 2)])
async def test_crash_during_a_send_waits_for_an_operator(
    client: Client, database: Database, effects_file: str, resolution: Resolution, sent: int
) -> None:
    submitted = await client.enqueue(send_once, Task(effects_file, hang=True), tenant="acme")
    async with worker_process(database.url) as process:
        await eventually(lambda: len(effects(effects_file)) == 1)
        process.kill()
        await process.wait()
    async with running(client, jobs, lease_seconds=ORDINARY_LEASE):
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
