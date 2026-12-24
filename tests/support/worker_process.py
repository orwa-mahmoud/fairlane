"""A worker in its own operating system process, so that a test can kill it.

    python -m support.worker_process DATABASE_URL MODULE [TENANT_LIMIT]

It runs the module's ``jobs``. With a limit, a tenant runs at most that many standard jobs at
once. The handlers below append to an effects file, which stands in for the outside world.
"""

import asyncio
import sys
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    Lane,
    SchedulingPolicy,
    Settings,
    Worker,
)
from support.workers import own

LEASE_SECONDS = 1.0
SETTINGS = Settings(lease_seconds=LEASE_SECONDS, poll_seconds=0.05, drain_seconds=5)

jobs = JobRegistry()


@dataclass
class Task:
    effects: str
    hang: bool = False
    """Stop for ever after the effect, but only in the first attempt."""


def effects(path: str) -> list[str]:
    return Path(path).read_text().splitlines()


def _affect(payload: Task, line: str) -> None:
    with Path(payload.effects).open("a") as file:
        file.write(line + "\n")


async def _hang_once(context: JobContext, payload: Task) -> None:
    if payload.hang and context.attempt == 1:
        await asyncio.Event().wait()


async def _work(context: JobContext, payload: Task) -> int:
    _affect(payload, f"{context.operation_key('work')} attempt {context.attempt}")
    await _hang_once(context, payload)
    return context.attempt


@jobs.job("repeatable", Task)
async def repeatable(context: JobContext, payload: Task) -> int:
    return await _work(context, payload)


@jobs.job("only-once", Task, max_attempts=1)
async def only_once(context: JobContext, payload: Task) -> int:
    return await _work(context, payload)


@jobs.job("send-once", Task)
async def send_once(context: JobContext, payload: Task) -> int:
    async def send() -> str:
        _affect(payload, "sent")
        await _hang_once(context, payload)
        return "receipt"

    await context.step("send", send, repeatable=False)
    return context.attempt


async def main(url: str, registry: str, tenant_limit: str = "") -> None:
    chosen: JobRegistry = import_module(registry).jobs
    limits: dict[str, int] = {Lane.STANDARD: int(tenant_limit)} if tenant_limit else {}
    policy = SchedulingPolicy(tenant_limits=limits)
    async with Client.connect(url, settings=SETTINGS) as client:
        await Worker(client, chosen, settings=own(client, compute_max=2), policy=policy).run()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
