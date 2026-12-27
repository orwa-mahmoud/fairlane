"""A worker may take jobs before it has a free slot for them."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio

from fairlane import Client, JobContext, JobEvent, JobRegistry, JobState, Settings, Worker
from fairlane.domain.jobs.registration import JobDefinition
from support.databases import Database
from support.jobs import Message
from support.workers import eventually, finished, own, running, until

AHEAD = 3
SHORT_LEASE_SECONDS = 1.5


@pytest_asyncio.fixture
async def client(database: Database, request: pytest.FixtureRequest) -> AsyncIterator[Client]:
    lease_seconds = getattr(request, "param", 30.0)
    settings = Settings(poll_seconds=0.05, lease_seconds=lease_seconds, jobs_ahead=AHEAD)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


class Gate:
    """Jobs that wait for a sign, and the order in which they started."""

    def __init__(self) -> None:
        self.jobs = JobRegistry()
        self.started: list[str] = []
        self.open = asyncio.Event()

    def define(self, *, max_attempts: int = 3) -> JobDefinition[Message, None]:
        @self.jobs.job("wait", Message, max_attempts=max_attempts)
        async def wait(context: JobContext, payload: Message) -> None:
            self.started.append(payload.text)
            await self.open.wait()

        return wait


async def taken(client: Client) -> int:
    return len(await client.jobs(tenant="acme", states=[JobState.RUNNING]))


async def submit(client: Client, job: JobDefinition[Message, None], names: str) -> list[str]:
    return [(await client.enqueue(job, Message(name), tenant="acme")).job_id for name in names]


@pytest.mark.parametrize("client", [SHORT_LEASE_SECONDS], indirect=True)
async def test_taken_jobs_start_in_order_without_another_look(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = Gate()
    ids = await submit(client, gate.define(), "abcd")
    async with running(client, gate.jobs, jobs_at_once=1):
        await until(lambda: _is(taken(client), 1 + AHEAD))
        # Longer than a lease, which has to be kept for a job that only waits here too.
        await asyncio.sleep(1.5 * SHORT_LEASE_SECONDS)
        assert gate.started == ["a"]

        # From here on, looking at the queue takes until the test allows it to end.
        look = client.store.ready
        may_end = asyncio.Event()

        async def look_slowly(*arguments: Any, **keywords: Any) -> Any:
            await may_end.wait()
            return await look(*arguments, **keywords)

        monkeypatch.setattr(client.store, "ready", look_slowly)
        gate.open.set()
        await eventually(lambda: gate.started == ["a", "b", "c", "d"])
        may_end.set()
        for job_id in ids:
            ended = await finished(client, job_id)
            assert (ended.state, ended.attempts) == (JobState.SUCCEEDED, 1)


async def test_a_slot_that_is_freed_during_the_claim_is_used(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = Gate()
    job = gate.define()
    claim = client.store.claim

    async with running(client, gate.jobs, jobs_at_once=1):
        first = (await submit(client, job, "a"))[0]
        await eventually(lambda: gate.started == ["a"])

        async def claim_slowly(*arguments: Any, **keywords: Any) -> Any:
            claimed = await claim(*arguments, **keywords)
            gate.open.set()
            await finished(client, first)
            return claimed

        monkeypatch.setattr(client.store, "claim", claim_slowly)
        second = (await submit(client, job, "b"))[0]
        assert (await finished(client, second)).state is JobState.SUCCEEDED


async def test_a_stopping_worker_gives_taken_jobs_back(client: Client) -> None:
    gate = Gate()
    ids = await submit(client, gate.define(), "abcd")
    async with running(client, gate.jobs, jobs_at_once=1) as worker:
        await until(lambda: _is(taken(client), 1 + AHEAD))
        worker.stop()
        await until(lambda: _is(taken(client), 1))
        gate.open.set()
    assert gate.started == ["a"]
    for job_id in ids[1:]:
        job = await client.get(job_id, tenant="acme")
        assert job is not None
        assert (job.state, job.attempts) == (JobState.WAITING, 0)


async def test_a_worker_that_is_cancelled_gives_taken_jobs_back(client: Client) -> None:
    gate = Gate()
    ids = await submit(client, gate.define(), "abcd")
    worker = Worker(client, gate.jobs, settings=own(client, jobs_at_once=1))
    task = asyncio.create_task(worker.run())
    await until(lambda: _is(taken(client), 1 + AHEAD))
    await eventually(lambda: gate.started == ["a"])
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    jobs = [await client.get(job_id, tenant="acme") for job_id in ids]
    assert [job and (job.state, job.attempts) for job in jobs] == [(JobState.WAITING, 0)] * 4


async def test_a_cancellation_that_meets_the_start_of_a_taken_job_leaves_its_place_free(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate = Gate()
    job = gate.define()
    ids = await submit(client, job, "ab")
    look = client.store.cancel_requests
    async with running(client, gate.jobs, jobs_at_once=1):

        async def look_while_it_starts(name: str) -> Any:
            wanted = await look(name)
            if ids[1] in wanted:
                gate.open.set()
                for _ in range(100):
                    if any(ids[1] in task.get_name() for task in asyncio.all_tasks()):
                        break
                    await asyncio.sleep(0)
                gate.open.clear()
            return wanted

        await until(lambda: _is(taken(client), 2))
        monkeypatch.setattr(client.store, "cancel_requests", look_while_it_starts)
        await client.cancel(ids[1], tenant="acme", actor="orla")
        assert (await finished(client, ids[1])).state is JobState.CANCELLED
        gate.open.set()
        third = (await submit(client, job, "c"))[0]
        assert (await finished(client, third)).state is JobState.SUCCEEDED


async def test_a_taken_job_can_be_cancelled_before_it_runs(client: Client) -> None:
    gate = Gate()
    ids = await submit(client, gate.define(), "ab")
    async with running(client, gate.jobs, jobs_at_once=1):
        await until(lambda: _is(taken(client), 2))
        await client.cancel(ids[1], tenant="acme", actor="orla")
        assert (await finished(client, ids[1])).state is JobState.CANCELLED
        gate.open.set()
        await finished(client, ids[0])
    assert gate.started == ["a"]
    events = [entry.event for entry in await client.history(ids[1], tenant="acme")]
    assert events == [JobEvent.CANCEL_REQUESTED, JobEvent.CANCELLED]


async def test_a_job_on_its_last_attempt_is_not_taken(client: Client) -> None:
    """If the worker died, such a job would fail without having run."""
    gate = Gate()
    ids = await submit(client, gate.define(max_attempts=1), "ab")
    async with running(client, gate.jobs, jobs_at_once=1):
        await eventually(lambda: gate.started == ["a"])
        await asyncio.sleep(0.3)  # Several looks at the queue.
        waiting = await client.get(ids[1], tenant="acme")
        assert waiting is not None
        assert waiting.state is JobState.WAITING
        gate.open.set()
        assert (await finished(client, ids[1])).state is JobState.SUCCEEDED


async def test_priority_decides_among_taken_jobs_when_the_clocks_differ(
    database: Database,
) -> None:
    """On the worker's own clock both would have waited long enough for the highest priority."""
    gate = Gate()
    job = gate.define()
    async with Client.connect(
        database.url,
        settings=Settings(poll_seconds=0.05, jobs_ahead=AHEAD),
        clock=lambda: datetime.now(UTC) - timedelta(days=30),
    ) as client:
        await client.migrate()
        async with running(client, gate.jobs, jobs_at_once=1):
            await submit(client, job, "a")
            await eventually(lambda: gate.started == ["a"])
            await submit(client, job, "b")
            await client.enqueue(job, Message("c"), tenant="acme", priority=50)
            await until(lambda: _is(taken(client), 3))
            gate.open.set()
            await eventually(lambda: gate.started == ["a", "c", "b"])


async def _is(count: Any, wanted: int) -> bool:
    return bool(await count == wanted)
