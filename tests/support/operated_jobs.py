"""Jobs for the command line tests. A flag file decides whether the outside world is healthy."""

import asyncio
from dataclasses import dataclass
from pathlib import Path

from fairlane import JobContext, JobRegistry, RetryPolicy
from fairlane.errors import JobFailedError, UncertainOutcomeError

jobs = JobRegistry()


@dataclass
class Delivery:
    flag: str
    note: str = "private-text"


@jobs.job(
    "deliver",
    Delivery,
    max_attempts=1,
    retry=RetryPolicy(first_delay_seconds=0),
    cpu_millicores=100,
    memory_mib=16,
)
async def deliver(context: JobContext, payload: Delivery) -> str:
    if not await asyncio.to_thread(Path(payload.flag).exists):
        raise JobFailedError("the courier is closed", code="COURIER_CLOSED")
    return f"delivered {payload.note}"


@jobs.job("post", Delivery, cpu_millicores=100, memory_mib=16)
async def post(context: JobContext, payload: Delivery) -> None:
    raise UncertainOutcomeError("the letter box did not answer")
