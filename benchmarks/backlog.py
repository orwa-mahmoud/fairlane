"""What one scheduling round costs as the queue and its history grow."""

import asyncio
import time
from collections.abc import Callable
from typing import Final

from benchmarks.measure import Trial, measured
from benchmarks.workloads import Site
from fairlane import Client, JobState, Lane, Resources
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import Settlement, WorkFilter
from support.databases import Database

ROUNDS: Final = 20
ROOM: Final = Resources(cpu_millicores=4000, memory_mib=4096, tasks=1, processes=1)
WORK: Final = WorkFilter(lanes=dict.fromkeys(Lane, ROOM), kinds=[("wait", 1)])

ONE_TENANT: Final = "one tenant"

STATISTICS: Final = {
    "postgres": "ANALYZE fairlane_jobs",
    "mysql": "ANALYZE TABLE fairlane_jobs",
    "sqlserver": "UPDATE STATISTICS fairlane_jobs",
}
"""What each server does by itself soon after many jobs arrive. SQLite never does."""

WRITERS: Final = 4
BATCH: Final = 500

type Shape = Callable[[int], JobSubmission]


def _job(tenant: str, *, kind: str = "wait", key: str | None = None) -> JobSubmission:
    return JobSubmission(tenant=tenant, kind=kind, payload="{}", ordering_key=key)


SHAPES: Final[dict[str, Shape]] = {
    ONE_TENANT: lambda _: _job("a"),
    "1,000 tenants": lambda number: _job(f"tenant-{number % 1000}"),
    "conversations of 100": lambda number: _job("a", key=f"chat-{number // 100}"),
    "one long conversation": lambda _: _job("a", key="chat"),
}


async def backlog(site: Site, trial: Trial) -> None:
    """Time rounds, claims and settlements on queues of ``queue_depth`` jobs in four shapes."""
    trial.expected_samples = ROUNDS
    database: Database = site.database
    async with site.client() as client:
        await client.migrate()
        for name, shape in SHAPES.items():
            await _fill(client, site, shape, site.options.queue_depth)
            with measured(trial, [client]):
                for _ in range(ROUNDS):
                    await _round(client, trial, name)
            await _empty(database)


async def history(site: Site, trial: Trial) -> None:
    """Time rounds on a short queue beside ``queue_depth`` finished jobs that are still kept."""
    trial.expected_samples = ROUNDS
    async with site.client() as client:
        await client.migrate()
        await _fill(client, site, SHAPES[ONE_TENANT], site.options.queue_depth)
        transaction = await site.database.begin()
        await transaction.run("UPDATE fairlane_jobs SET state = 'succeeded', finished_at = 0")
        await transaction.commit()
        await transaction.close()
        await _fill(client, site, SHAPES[ONE_TENANT], 2 * ROUNDS)
        with measured(trial, [client]):
            for _ in range(ROUNDS):
                await _round(client, trial, "beside history")


async def _round(client: Client, trial: Trial, name: str) -> None:
    """Do what a worker does for one job, and time each part."""
    started = time.monotonic()
    view = await client.store.ready(WORK)
    trial.add(f"{name}: round", time.monotonic() - started)
    started = time.monotonic()
    first = view.candidates[0].job_id
    jobs = await client.store.claim([first], owner="w", lease_seconds=60)
    trial.add(f"{name}: claim", time.monotonic() - started)
    if first not in jobs:
        trial.problems.append("a candidate could not be claimed")
        return
    started = time.monotonic()
    await client.store.settle([(jobs[first], Settlement(state=JobState.SUCCEEDED))])
    trial.add(f"{name}: settle", time.monotonic() - started)
    trial.completed_jobs += 1


async def _fill(client: Client, site: Site, shape: Shape, jobs: int) -> None:
    batches = iter(range(0, jobs, BATCH))

    async def write() -> None:
        for first in batches:
            transaction = await site.database.begin()
            for number in range(first, min(first + BATCH, jobs)):
                await client.store.enqueue(shape(number), connection=transaction.connection)
            await transaction.commit()
            await transaction.close()

    # SQLite has one writer at a time.
    writers = 1 if site.engine == "sqlite" else WRITERS
    await asyncio.gather(*(write() for _ in range(writers)))
    if statement := STATISTICS.get(site.engine):
        transaction = await site.database.begin()
        await transaction.run(statement)
        await transaction.commit()
        await transaction.close()


async def _empty(database: Database) -> None:
    transaction = await database.begin()
    await transaction.run("DELETE FROM fairlane_jobs")
    await transaction.commit()
    await transaction.close()
