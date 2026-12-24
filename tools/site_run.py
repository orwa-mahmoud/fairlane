"""Record the run that the website plays back.

uv run --locked python -m tools.site_run website/src/data/run.json

One worker serves three tenants on SQLite. One of them has 1,500 exports waiting before the worker
starts. Every time in the result was measured while the jobs ran.
"""

import asyncio
import json
import sys
import tempfile
import time
from dataclasses import asdict, dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import Any

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    Lane,
    Settings,
    Worker,
)
from fairlane.domain.jobs.registration import JobDefinition

SECONDS = 8.0
BACKLOG = 1500
SLOTS = 12
LANES = "interactive:25%-100%,heavy:25%-100%"
"""Three of the 12 places are always free for replies and three for long reports."""
TENANTS = ("globex", "initech", "acme")

jobs = JobRegistry()


@dataclass
class Work:
    seconds: float


@dataclass
class Run:
    """One job. Times are seconds after the worker started."""

    tenant: str | None
    lane: str
    submitted: float
    started: float
    ended: float


@dataclass
class Later:
    """A job that is submitted while the worker runs."""

    at: float
    definition: JobDefinition[Work, None]
    work: Work
    tenant: str | None


@dataclass
class Recording:
    """What happened, by the clock of this process."""

    zero: float = 0.0
    submitted: dict[str, float] = field(default_factory=dict)
    runs: list[Run] = field(default_factory=list)

    def now(self) -> float:
        return round(time.monotonic() - self.zero, 3)


recording = Recording()


async def _run(context: JobContext, work: Work, lane: Lane) -> None:
    started = recording.now()
    await asyncio.sleep(work.seconds)
    submitted = recording.submitted.get(context.job_id, 0.0)
    recording.runs.append(Run(context.tenant, lane.value, submitted, started, recording.now()))


@jobs.job("reply", Work, cpu_millicores=100, memory_mib=100, lane=Lane.INTERACTIVE)
async def reply(context: JobContext, work: Work) -> None:
    await _run(context, work, Lane.INTERACTIVE)


@jobs.job("export", Work, cpu_millicores=100, memory_mib=100, lane=Lane.STANDARD)
async def export(context: JobContext, work: Work) -> None:
    await _run(context, work, Lane.STANDARD)


@jobs.job("report", Work, cpu_millicores=100, memory_mib=100, lane=Lane.HEAVY)
async def report(context: JobContext, work: Work) -> None:
    await _run(context, work, Lane.HEAVY)


def export_seconds(number: int) -> float:
    """Vary the length, so that slots become free one after another."""
    return 0.5 + number * 7 % 11 * 0.05


async def record(path: Path) -> dict[str, Any]:
    room = 100 * SLOTS
    settings = Settings(cpu_millicores=room, memory_mib=room, lanes=LANES)
    async with Client.connect(f"sqlite:///{path}") as client:
        await client.migrate()
        for number in range(BACKLOG):
            work = Work(export_seconds(number))
            await client.enqueue(export, work, tenant="acme")

        async def submit(later: Later) -> None:
            await asyncio.sleep(max(0.0, later.at - recording.now()))
            asked = recording.now()
            job = await client.enqueue(later.definition, later.work, tenant=later.tenant)
            recording.submitted[job.job_id] = asked

        planned = [Later(1.0, report, Work(4.2), "initech")]
        planned += [
            Later(2.5, export, Work(export_seconds(number)), "globex") for number in range(4)
        ]
        planned += [
            Later(
                0.3 + number * 0.46, reply, Work(0.25 + number * 5 % 8 * 0.05), TENANTS[number % 3]
            )
            for number in range(16)
        ]

        worker = Worker(client, jobs, settings=settings)
        recording.zero = time.monotonic()
        running = asyncio.create_task(worker.run())
        async with asyncio.TaskGroup() as group:
            for later in planned:
                group.create_task(submit(later))
        await asyncio.sleep(max(0.0, SECONDS + 1.0 - recording.now()))
        worker.stop()
        await running
        shown = [run for run in recording.runs if run.started < SECONDS]
        return {
            "version": version("fairlane"),
            "database": "SQLite",
            "seconds": SECONDS,
            "slots": SLOTS,
            "lanes": LANES,
            "backlog": BACKLOG,
            "runs": [asdict(run) for run in sorted(shown, key=lambda run: run.started)],
        }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        result = asyncio.run(record(Path(folder, "run.sqlite3")))
    Path(sys.argv[1]).write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
