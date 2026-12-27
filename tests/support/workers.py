"""Running a worker inside a test."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any

from fairlane import Client, Job, JobRegistry, SchedulingPolicy, Settings, Worker
from fairlane.application.own_order import Pick
from fairlane.domain.events import Observer

DEADLINE_SECONDS = 10


def own(client: Client, **changes: Any) -> Settings:
    """Return the client's settings with a worker's own numbers and lanes. It runs 20 jobs."""
    return replace(client.settings, **({"jobs_at_once": 20} | changes))


@asynccontextmanager
async def running(
    client: Client,
    registry: JobRegistry,
    *,
    policy: SchedulingPolicy | None = None,
    pick: Pick | None = None,
    observers: Sequence[Observer] = (),
    **changes: Any,
) -> AsyncIterator[Worker]:
    """Run a worker with ``changes`` to its settings for the length of a block, then drain it."""
    settings = own(client, **changes)
    worker = Worker(
        client, registry, settings=settings, policy=policy, pick=pick, observers=observers
    )
    task = asyncio.create_task(worker.run())
    try:
        yield worker
    finally:
        worker.stop()
        async with asyncio.timeout(DEADLINE_SECONDS):
            await task


async def eventually(
    condition: Callable[[], bool], *, timeout_seconds: float = DEADLINE_SECONDS
) -> None:
    """Wait for something another task is about to make true."""
    async with asyncio.timeout(timeout_seconds):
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


async def finished(client: Client, job_id: str, *, tenant: str | None = "acme") -> Job:
    return await client.wait(job_id, tenant=tenant, timeout_seconds=DEADLINE_SECONDS)
