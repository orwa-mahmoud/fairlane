"""Jobs that leave a trace outside the database, so that a test can reconcile both.

Each line is appended in one write, which keeps lines of several processes whole. Times come from
the host's monotonic clock, which every process shares.
"""

import asyncio
import json
import os
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from pathlib import Path

from fairlane import JobContext, JobRegistry, RetryPolicy
from support.effects import add_effect

jobs = JobRegistry()
add = jobs.writes("add-effect")(add_effect)


@dataclass
class Work:
    trace: str
    seconds: float


@dataclass(frozen=True)
class Trace:
    what: str
    job_id: str
    attempt: int
    pid: int
    at: float


def read_trace(path: Path) -> list[Trace]:
    return [Trace(**json.loads(line)) for line in path.read_text().splitlines()]


def _leave(payload: Work, context: JobContext, what: str) -> None:
    trace = Trace(what, context.job_id, context.attempt, os.getpid(), time.monotonic())
    descriptor = os.open(payload.trace, os.O_APPEND | os.O_WRONLY)
    try:
        os.write(descriptor, (json.dumps(asdict(trace)) + "\n").encode())
    finally:
        os.close(descriptor)


@contextmanager
def _traced(payload: Work, context: JobContext) -> Iterator[None]:
    """Record when an attempt begins and ends, also when its worker stops it."""
    _leave(payload, context, "begin")
    try:
        yield
    finally:
        _leave(payload, context, "end")


@jobs.job("repeatable", Work, max_attempts=50, retry=RetryPolicy(first_delay_seconds=0.05))
async def repeatable(context: JobContext, payload: Work) -> None:
    with _traced(payload, context):
        await asyncio.sleep(payload.seconds)
        _leave(payload, context, "effect")


@jobs.job("send-once", Work, max_attempts=50, retry=RetryPolicy(first_delay_seconds=0.05))
async def send_once(context: JobContext, payload: Work) -> None:
    async def send() -> None:
        await asyncio.sleep(payload.seconds / 2)
        _leave(payload, context, "effect")
        await asyncio.sleep(payload.seconds / 2)

    with _traced(payload, context):
        await context.step("send", send, repeatable=False)


@jobs.job("pay", Work, max_attempts=50, retry=RetryPolicy(first_delay_seconds=0.05))
async def pay(context: JobContext, payload: Work) -> None:
    with _traced(payload, context):
        await asyncio.sleep(payload.seconds)
        await context.finish(add, context.job_id)
