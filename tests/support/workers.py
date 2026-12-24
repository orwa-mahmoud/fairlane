"""Running a worker inside a test."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager

from fairlane import Client, Job, JobRegistry, Resources, SchedulingPolicy, Worker
from fairlane.domain.events import Observer
from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.roles import WorkerRole

DEADLINE_SECONDS = 10


def role(*, tasks: int = 20, processes: int = 0) -> WorkerRole:
    """Serve standard jobs with room for ``tasks`` of them."""
    limit = Resources(cpu_millicores=10_000, memory_mib=100_000, tasks=tasks, processes=processes)
    return WorkerRole.dedicated(Lane.STANDARD, WorkerBudget(limit=limit))


STANDARD_ROLE = role()


@asynccontextmanager
async def running(
    client: Client,
    registry: JobRegistry,
    *,
    role: WorkerRole | None = None,
    policy: SchedulingPolicy | None = None,
    observers: Sequence[Observer] = (),
) -> AsyncIterator[Worker]:
    """Run a worker for the length of a block, then drain it."""
    worker = Worker(
        client, registry, role=role or STANDARD_ROLE, policy=policy, observers=observers
    )
    task = asyncio.create_task(worker.run())
    try:
        yield worker
    finally:
        worker.stop()
        async with asyncio.timeout(DEADLINE_SECONDS):
            await task


async def eventually(condition: Callable[[], bool]) -> None:
    """Wait for something another task is about to make true."""
    async with asyncio.timeout(DEADLINE_SECONDS):
        while True:
            if condition():
                return
            await asyncio.sleep(0.005)


async def until(
    condition: Callable[[], Awaitable[bool]], *, timeout_seconds: float = DEADLINE_SECONDS
) -> None:
    """Wait for something that has to be read from the database."""
    async with asyncio.timeout(timeout_seconds):
        while True:
            if await condition():
                return
            await asyncio.sleep(0.005)


async def finished(client: Client, job_id: str, *, tenant: str = "acme") -> Job:
    return await client.wait(job_id, tenant=tenant, timeout_seconds=DEADLINE_SECONDS)
