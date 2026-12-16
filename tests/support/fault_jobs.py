"""Jobs that leave a trace outside the database, so that a test can reconcile both.

Each line is appended in one write, which keeps lines of several processes whole. Times come from
the host's monotonic clock, which every process shares.
"""

import asyncio
import json
import os
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from fairlane import JobContext, JobRegistry, RetryPolicy

jobs = JobRegistry()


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


@jobs.job("repeatable", Work, max_attempts=50, retry=RetryPolicy(first_delay_seconds=0.05))
async def repeatable(context: JobContext, payload: Work) -> None:
    _leave(payload, context, "begin")
    await asyncio.sleep(payload.seconds)
    _leave(payload, context, "effect")
    _leave(payload, context, "end")


@jobs.job("send-once", Work, max_attempts=50, retry=RetryPolicy(first_delay_seconds=0.05))
async def send_once(context: JobContext, payload: Work) -> None:
    async def send() -> None:
        await asyncio.sleep(payload.seconds / 2)
        _leave(payload, context, "effect")
        await asyncio.sleep(payload.seconds / 2)

    _leave(payload, context, "begin")
    await context.step("send", send, repeatable=False)
    _leave(payload, context, "end")
