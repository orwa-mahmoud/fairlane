"""Real worker processes are killed and frozen while producers submit.

Run with ``--faults``. The seed in a test's name fixes what is submitted and when workers are
interrupted. The operating system still decides how the processes interleave, so a rare failure
may need several runs of its seed to appear again.
"""

import asyncio
import logging
import os
import random
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from fairlane import Client, Job, JobState, Resolution, Retention
from support.databases import Database
from support.effects import create_effects, effects
from support.fault_jobs import Work, pay, read_trace, repeatable, send_once
from support.processes import PYTHON, PYTHON_ENVIRONMENT, TESTS, pause, resume
from support.reconcile import reconcile
from support.workers import until

pytestmark = pytest.mark.faults
logger = logging.getLogger(__name__)

LEASE_SECONDS = 1.0
POLL_SECONDS = 0.1
WORKERS = 3
JOBS = 90
INTERRUPTIONS = 14
SETTLE_SECONDS = 90
TENANTS = [f"tenant-{number}" for number in range(3)]
UNSETTLED = [JobState.WAITING, JobState.RUNNING, JobState.RETRYING, JobState.UNCERTAIN]


class Fleet:
    """Worker processes that are replaced under the same name after each loss."""

    def __init__(self, url: str, *, jobs_ahead: int = 0, tenant_limit: int = 0) -> None:
        self._url = url
        self._tenant_limit = tenant_limit
        self._environment = {
            **os.environ,
            **PYTHON_ENVIRONMENT,
            "FAIRLANE_DATABASE_URL": url,
            "FAIRLANE_LEASE_SECONDS": str(LEASE_SECONDS),
            "FAIRLANE_POLL_SECONDS": str(POLL_SECONDS),
            "FAIRLANE_POOL_SIZE": "3",
            "FAIRLANE_JOBS_AHEAD": str(jobs_ahead),
        }
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self.interruptions: dict[int, float] = {}

    async def start(self, name: str) -> None:
        """Run the worker command, or a program with a limit for each tenant, which it lacks."""
        command = ["fairlane", "worker", "support.fault_jobs:jobs", "--name", name]
        command += ["--jobs-at-once", "12"]
        if self._tenant_limit:
            limit = str(self._tenant_limit)
            command = ["support.worker_process", self._url, "support.fault_jobs", limit]
        self._processes[name] = await asyncio.create_subprocess_exec(
            PYTHON,
            "-m",
            *command,
            cwd=TESTS,
            env=self._environment,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )

    async def kill_and_replace(self, name: str) -> None:
        process = self._processes[name]
        process.kill()
        await process.wait()
        self.interruptions.setdefault(process.pid, time.monotonic())
        await self.start(name)

    async def freeze(self, name: str, seconds: float) -> None:
        """Pause a worker past its lease. It wakes up believing that it still owns its jobs."""
        process = self._processes[name]
        self.interruptions.setdefault(process.pid, time.monotonic())
        pause(process.pid)
        await asyncio.sleep(seconds)
        resume(process.pid)
        await asyncio.sleep(0.3)  # Let it try to finish what it no longer owns.
        await self.kill_and_replace(name)

    async def stop(self) -> None:
        for process in self._processes.values():
            process.terminate()
        for process in self._processes.values():
            await process.wait()


@asynccontextmanager
async def fleet(url: str, *, jobs_ahead: int = 0, tenant_limit: int = 0) -> AsyncIterator[Fleet]:
    chosen = Fleet(url, jobs_ahead=jobs_ahead, tenant_limit=tenant_limit)
    for number in range(WORKERS):
        await chosen.start(f"worker-{number}")
    try:
        yield chosen
    finally:
        await chosen.stop()


async def submit(clients: list[Client], trace: Path, choose: random.Random) -> list[str]:
    """Submit every job twice, through two connections at the same moment."""
    accepted = []
    for number in range(JOBS):
        kind = (send_once, repeatable, pay)[number % 3]
        payload = Work(str(trace), choose.uniform(0.1, 1.2))
        options: dict[str, Any] = {
            "tenant": choose.choice(TENANTS),
            "ordering_key": choose.choice([None, "a", "b", "c"]),
            "idempotency_key": f"job-{number}",
        }
        results = await asyncio.gather(
            *(client.enqueue(kind, payload, **options) for client in clients)
        )
        assert results[0].job_id == results[1].job_id
        assert sum(result.replayed for result in results) == 1
        accepted.append(results[0].job_id)
        await asyncio.sleep(choose.uniform(0, 0.15))
    return accepted


async def disturb(workers: Fleet, choose: random.Random) -> None:
    for _ in range(INTERRUPTIONS):
        await asyncio.sleep(choose.uniform(0.1, 0.5))
        name = f"worker-{choose.randrange(WORKERS)}"
        if choose.random() < 0.3:
            await workers.freeze(name, LEASE_SECONDS * 1.5)
        else:
            await workers.kill_and_replace(name)


async def resolve_by_checking(client: Client, trace: Path, job: Job) -> None:
    """Do what an operator does: look whether the message went out, and say so."""
    sent = any(line.job_id == job.id and line.what == "effect" for line in read_trace(trace))
    await client.resolve(job, Resolution.CONTINUE if sent else Resolution.REPEAT, actor="orla")


async def settle_everything(client: Client, trace: Path) -> None:
    """Resolve uncertain jobs until no job is left to run."""

    async def all_settled() -> bool:
        remaining = 0
        for tenant in TENANTS:
            jobs = await client.jobs(tenant=tenant, states=UNSETTLED, limit=500)
            remaining += len(jobs)
            for job in jobs:
                if job.state is JobState.UNCERTAIN:
                    await resolve_by_checking(client, trace, job)
        return remaining == 0

    await until(all_settled, timeout_seconds=SETTLE_SECONDS)


@pytest.mark.parametrize(
    ("seed", "jobs_ahead", "tenant_limit"), [(1, 0, 0), (2, 0, 0), (3, 0, 0), (4, 6, 0), (5, 0, 3)]
)
async def test_every_job_is_accounted_for_after_worker_losses(
    database: Database, tmp_path: Path, seed: int, jobs_ahead: int, tenant_limit: int
) -> None:
    trace = tmp_path / "trace"
    trace.touch()
    async with Client.connect(database.url) as first, Client.connect(database.url) as second:
        await first.migrate()
        await create_effects(database)
        setup = {"jobs_ahead": jobs_ahead, "tenant_limit": tenant_limit}
        async with fleet(database.url, **setup) as workers:
            submitted, _ = await asyncio.gather(
                submit([first, second], trace, random.Random(seed)),
                disturb(workers, random.Random(-seed)),
            )
            # Every frozen worker is gone by now, so nothing can still act for an old attempt.
            await settle_everything(first, trace)

        jobs = {
            job.id: job for tenant in TENANTS for job in await first.jobs(tenant=tenant, limit=500)
        }
        histories = {
            job.id: await first.history(job.id, tenant=job.submission.tenant)
            for job in jobs.values()
        }
        findings = reconcile(submitted, jobs, histories, read_trace(trace), workers.interruptions)
        logger.info("seed %d: %s", seed, findings)
        assert findings.violations == {}
        paid = sorted(job.id for job in jobs.values() if job.submission.kind == "pay")
        assert await effects(database) == paid, "Each change is made once, with its job's end."
        assert findings.lost_attempts > 0, "No worker was lost during a job, so nothing was tested."
        if not tenant_limit:  # A lost job of a tenant at its limit also waits for a place.
            assert findings.slowest_recovery_seconds < 2 * LEASE_SECONDS + 20 * POLL_SECONDS


async def test_expired_key_accepts_the_request_as_new_work(
    client: Client, database: Database, tmp_path: Path
) -> None:
    trace = tmp_path / "trace"
    trace.touch()
    payload = Work(str(trace), 0.0)
    first = await client.enqueue(repeatable, payload, tenant="acme", idempotency_key="k")
    async with fleet(database.url):
        await client.wait(first.job_id, tenant="acme", timeout_seconds=30)
        everything = Retention(succeeded_days=0, failed_days=0, history_days=0, key_days=0)
        await client.clean_up(everything, tenant="acme")
        second = await client.enqueue(repeatable, payload, tenant="acme", idempotency_key="k")
        assert (second.replayed, second.job_id != first.job_id) == (False, True)
        await client.wait(second.job_id, tenant="acme", timeout_seconds=30)
