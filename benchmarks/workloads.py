"""The workloads. Each one measures on a fresh database and fills one trial."""

import asyncio
import os
import random
import sys
import time
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, Final

from benchmarks.measure import Trial, measured, resident_mib
from fairlane import (
    ALL,
    Client,
    JobContext,
    JobRegistry,
    JobState,
    Lane,
    Resources,
    RetryPolicy,
    Settings,
    Worker,
)
from fairlane.domain.jobs.policies import FINISHED
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.errors import JobFailedError
from support.databases import Database
from support.fault_jobs import Work, read_trace, repeatable

TESTS: Final = Path(__file__).parents[1] / "tests"
ATTEMPTS_AFTER_LOSS: Final = 2
SECONDS_BETWEEN_COUNTS: Final = 0.1
SECONDS_A_MINUTE: Final = 60
WAIT_SECONDS: Final = 0.02
"""Stands in for a call to another service."""


@dataclass(frozen=True)
class Options:
    """What a run varies. All of it is stored with the result."""

    jobs: int = 200
    concurrency: int = 16
    queue_depth: int = 1500
    job_seconds: float = WAIT_SECONDS
    """How long a job of ``steps``, ``waits`` and ``second-tenant`` waits."""
    tenant_limit: int = 0
    """The most jobs one tenant may run at once. 0 sets no limit."""
    progress_reports: int = 0
    """How often each of these jobs reports its progress."""
    arrivals_a_second: int = 100
    minutes: int = 10
    """How often and how long ``sustained`` submits a job."""
    pool_size: int = 5
    poll_seconds: float = 0.5
    lease_seconds: float = 2.0


@dataclass
class Site:
    """Where a trial runs."""

    engine: str
    url: str
    options: Options
    seed: int
    warmup: int
    database: Database
    scratch: str
    """A folder for files that a workload needs."""
    redis_url: str | None = None
    started: dict[str, float] = field(default_factory=dict)
    """When each job's handler began, by job id."""

    def client(self, *, pool_size: int | None = None, **changes: Any) -> Client:
        options = self.options
        settings = Settings(
            pool_size=pool_size or options.pool_size,
            poll_seconds=options.poll_seconds,
            lease_seconds=options.lease_seconds,
        )
        return Client.connect(self.url, settings=settings, redis_url=self.redis_url, **changes)


@dataclass(frozen=True)
class Request:
    """One planned submission."""

    tenant: str
    ordering_key: str | None


def plan(seed: int, jobs: int, *, tenants: int, keys: int) -> list[Request]:
    """Draw a workload. The same arguments always give the same requests."""
    choose = random.Random(seed)
    return [
        Request(
            tenant=f"tenant-{choose.randrange(tenants)}",
            ordering_key=f"key-{choose.randrange(keys)}" if keys else None,
        )
        for _ in range(jobs)
    ]


@dataclass
class Task:
    seconds: float = WAIT_SECONDS


def registry(site: Site) -> JobRegistry:
    jobs = JobRegistry()

    @jobs.job("wait", Task)
    async def wait(context: JobContext, payload: Task) -> None:
        site.started[context.job_id] = time.monotonic()
        parts = site.options.progress_reports + 1
        for part in range(1, parts):
            await asyncio.sleep(payload.seconds / parts)
            context.progress(100 * part // parts)
        await asyncio.sleep(payload.seconds / parts)

    @jobs.job("fail", Task, max_attempts=1, retry=RetryPolicy(first_delay_seconds=0))
    async def fail(context: JobContext, payload: Task) -> None:
        site.started[context.job_id] = time.monotonic()
        raise JobFailedError("expected by the benchmark")

    return jobs


def role(tasks: int) -> WorkerRole:
    """Limit a worker by its task slots only."""
    limit = Resources(cpu_millicores=100_000, memory_mib=100_000, tasks=tasks)
    return WorkerRole.dedicated(Lane.STANDARD, WorkerBudget(limit=limit))


@asynccontextmanager
async def working(
    client: Client, jobs: JobRegistry, *, tasks: int, tenant_limit: int = 0
) -> AsyncIterator[Worker]:
    limits = {Lane.STANDARD: tenant_limit} if tenant_limit else {}
    policy = SchedulingPolicy(tenant_limits=limits)
    worker = Worker(client, jobs, role=role(tasks), policy=policy)
    running = asyncio.create_task(worker.run())
    try:
        yield worker
    finally:
        worker.stop()
        await running


async def drain(client: Client, job_ids: Sequence[tuple[str, str]], state: JobState) -> int:
    """Wait for jobs given by tenant and id, and count those that ended as expected."""
    reached = 0
    for tenant, job_id in job_ids:
        job = await client.wait(job_id, tenant=tenant, timeout_seconds=120)
        reached += job.state is state
    return reached


async def _finished(client: Client, jobs: int) -> int:
    """Wait until so many jobs have ended, asking seldom, and count those that succeeded."""
    while True:
        counts = await client.counts(tenant=ALL)
        if sum(counts[state] for state in FINISHED) >= jobs:
            return counts[JobState.SUCCEEDED]
        await asyncio.sleep(SECONDS_BETWEEN_COUNTS)


async def submit(
    client: Client,
    jobs: JobRegistry,
    requests: Sequence[Request],
    *,
    seconds: float = WAIT_SECONDS,
    connection: object | None = None,
) -> list[tuple[str, str]]:
    definition = jobs.resolve("wait", 1)
    submitted = []
    for request in requests:
        result = await client.enqueue(
            definition,
            Task(seconds),
            tenant=request.tenant,
            ordering_key=request.ordering_key,
            connection=connection,
        )
        submitted.append((request.tenant, result.job_id))
    return submitted


async def fill(
    site: Site, client: Client, jobs: JobRegistry, requests: Sequence[Request]
) -> list[tuple[str, str]]:
    """Store jobs of ``job_seconds`` in one transaction, before anything is measured."""
    transaction = await site.database.begin()
    submitted = await submit(
        client,
        jobs,
        requests,
        seconds=site.options.job_seconds,
        connection=transaction.connection,
    )
    await transaction.commit()
    await transaction.close()
    return submitted


async def warm_up(site: Site, client: Client, jobs: JobRegistry) -> None:
    """Open connections and fill caches with jobs that are not measured."""
    submitted = await submit(client, jobs, [Request("warmup", None)] * site.warmup)
    await drain(client, submitted, JobState.SUCCEEDED)


async def idle_start(site: Site, trial: Trial) -> None:
    """Submit single jobs to an idle worker, from its own process's client and from another.

    A submission returns once the database has stored the job. The second time starts there.
    """
    jobs = registry(site)
    trial.expected_samples = min(site.options.jobs, 100)
    async with site.client() as local, site.client() as remote:
        await local.migrate()
        async with working(local, jobs, tasks=site.options.concurrency):
            await warm_up(site, local, jobs)
            with measured(trial, [local, remote]):
                for _ in range(trial.expected_samples):
                    for name, client in (("same process", local), ("other client", remote)):
                        before = time.monotonic()
                        ((tenant, job_id),) = await submit(client, jobs, [Request("a", None)])
                        stored = time.monotonic()
                        await local.wait(job_id, tenant=tenant, timeout_seconds=60)
                        started = site.started[job_id]
                        trial.add(f"start delay, {name}", started - before)
                        trial.add(f"start delay once stored, {name}", max(0.0, started - stored))
                        trial.completed_jobs += 1


async def waits(site: Site, trial: Trial) -> None:
    """Work off a backlog of short waits and time when each job starts."""
    jobs = registry(site)
    trial.expected_samples = site.options.jobs
    requests = plan(site.seed, site.options.jobs, tenants=4, keys=0)
    async with site.client() as client:
        await client.migrate()
        async with working(client, jobs, tasks=site.options.concurrency):
            await warm_up(site, client, jobs)
        submitted = await fill(site, client, jobs, requests)
        with measured(trial, [client]):
            began = time.monotonic()
            async with working(
                client,
                jobs,
                tasks=site.options.concurrency,
                tenant_limit=site.options.tenant_limit,
            ):
                trial.completed_jobs = await _finished(client, len(submitted) + site.warmup)
                trial.completed_jobs -= site.warmup
        for _, job_id in submitted:
            if job_id in site.started:
                trial.add("start after the worker began", site.started[job_id] - began)


async def sustained(site: Site, trial: Trial) -> None:
    """Submit jobs evenly for minutes, and compare the memory after one minute and at the end."""
    jobs, options = registry(site), site.options
    trial.expected_samples = options.arrivals_a_second * SECONDS_A_MINUTE * options.minutes
    submitted: dict[str, float] = {}
    async with site.client() as client:
        await client.migrate()
        async with working(client, jobs, tasks=options.concurrency):
            await warm_up(site, client, jobs)
            with measured(trial, [client]):
                began = time.monotonic()
                for number in range(trial.expected_samples):
                    await asyncio.sleep(
                        began + number / options.arrivals_a_second - time.monotonic()
                    )
                    before = time.monotonic()
                    ((_, job_id),) = await submit(client, jobs, [Request("a", None)])
                    submitted[job_id] = before
                    if number == options.arrivals_a_second * SECONDS_A_MINUTE:
                        trial.figures["memory after one minute, MiB"] = resident_mib(os.getpid())
                trial.completed_jobs = await _finished(client, len(submitted) + site.warmup)
                trial.completed_jobs -= site.warmup
    for job_id, before in submitted.items():
        if job_id in site.started:
            trial.add("start delay", site.started[job_id] - before)


async def second_tenant(site: Site, trial: Trial) -> None:
    """Submit for a second tenant while the first has a deep backlog.

    A backlog that runs out makes the trial invalid, because the rest would measure an idle worker.
    """
    jobs, options = registry(site), site.options
    trial.expected_samples = 20
    async with site.client() as client:
        await client.migrate()
        await fill(site, client, jobs, [Request("flood", None)] * options.queue_depth)
        async with working(
            client, jobs, tasks=options.concurrency, tenant_limit=options.tenant_limit
        ):
            await until(lambda: bool(site.started))
            with measured(trial, [client]):
                for _ in range(trial.expected_samples):
                    before = time.monotonic()
                    ((tenant, job_id),) = await submit(
                        client, jobs, [Request("second", None)], seconds=options.job_seconds
                    )
                    stored = time.monotonic()
                    await client.wait(job_id, tenant=tenant, timeout_seconds=60)
                    started = site.started[job_id]
                    trial.add("second tenant's start delay", started - before)
                    trial.add("second tenant's start delay once stored", max(0.0, started - stored))
                    trial.completed_jobs += 1
            if not await client.jobs(tenant="flood", states=[JobState.WAITING], limit=1):
                trial.problems.append("the backlog was gone before the last sample")


async def ordering(site: Site, trial: Trial) -> None:
    """Two workers share keyed jobs. A start out of order makes the trial invalid."""
    jobs = registry(site)
    trial.expected_samples = site.options.jobs
    requests = plan(site.seed, site.options.jobs, tenants=2, keys=8)
    async with site.client() as first, site.client() as second:
        await first.migrate()
        submitted = await submit(first, jobs, requests)
        with measured(trial, [first, second]):
            began = time.monotonic()
            async with (
                working(first, jobs, tasks=site.options.concurrency),
                working(second, jobs, tasks=site.options.concurrency),
            ):
                trial.completed_jobs = await drain(first, submitted, JobState.SUCCEEDED)
        latest: dict[Request, float] = {}
        for request, (_, job_id) in zip(requests, submitted, strict=True):
            start = site.started[job_id]
            if start < latest.get(request, 0.0):
                trial.problems.append(f"job {job_id} started out of order")
            latest[request] = start
            trial.add("start after the workers began", start - began)


async def delayed(site: Site, trial: Trial) -> None:
    """Measure how late delayed jobs start. Starting early makes the trial invalid."""
    jobs = registry(site)
    trial.expected_samples = min(site.options.jobs, 100)
    choose = random.Random(site.seed)
    async with site.client() as client:
        await client.migrate()
        async with working(client, jobs, tasks=trial.expected_samples):
            await warm_up(site, client, jobs)
            with measured(trial, [client]):
                soon = datetime.now(UTC) + timedelta(seconds=1)
                submitted = [
                    await client.enqueue(
                        jobs.resolve("wait", 1),
                        Task(),
                        tenant="a",
                        due_at=soon + timedelta(seconds=choose.uniform(0, 2)),
                    )
                    for _ in range(trial.expected_samples)
                ]
                for job in submitted:
                    ended = await client.wait(job.job_id, tenant="a", timeout_seconds=60)
                    if ended.started_at is None:
                        continue
                    late = (ended.started_at - ended.due_at).total_seconds()  # One clock.
                    if late < 0:
                        trial.problems.append(f"job {ended.id} started early")
                    trial.add("start after the due time", late)
                    trial.completed_jobs += 1


async def renewals(site: Site, trial: Trial) -> None:
    """Run jobs three leases long. A second attempt means a renewal failed."""
    jobs = registry(site)
    trial.expected_samples = site.options.concurrency
    seconds = 3 * site.options.lease_seconds
    async with site.client() as client:
        await client.migrate()
        async with working(client, jobs, tasks=site.options.concurrency):
            await warm_up(site, client, jobs)
            with measured(trial, [client]):
                submitted = [
                    await client.enqueue(jobs.resolve("wait", 1), Task(seconds), tenant="a")
                    for _ in range(trial.expected_samples)
                ]
                for job in submitted:
                    ended = await client.wait(job.job_id, tenant="a", timeout_seconds=120)
                    if ended.attempts != 1 or ended.finished_at is None or ended.started_at is None:
                        trial.problems.append(f"job {ended.id} needed {ended.attempts} attempts")
                        continue
                    took = (ended.finished_at - ended.started_at).total_seconds()
                    trial.add("time beyond the handler's own", took - seconds)
                    trial.completed_jobs += 1


async def replacement(site: Site, trial: Trial) -> None:
    """Kill a worker process during a job and time the next attempt, on another worker."""
    trial.expected_samples = 5
    trace = Path(site.scratch) / "trace"
    trace.write_text("")
    async with site.client() as client:
        await client.migrate()
        with measured(trial, [client]):
            for number in range(trial.expected_samples):
                async with worker_command(site, f"first-{number}") as first:
                    work = Work(str(trace), 0.5)
                    submitted = await client.enqueue(repeatable, work, tenant="a")
                    await until(partial(_has_begun, trace, submitted.job_id))
                    async with worker_command(site, f"second-{number}"):
                        first.kill()
                        killed = time.monotonic()
                        await client.wait(submitted.job_id, tenant="a", timeout_seconds=60)
                begins = _begins(trace, submitted.job_id)
                if len(begins) == ATTEMPTS_AFTER_LOSS:
                    trial.add("from the kill to the next attempt", begins[1] - killed)
                    trial.completed_jobs += 1


async def failure(site: Site, trial: Trial) -> None:
    """Time how soon a failed job can be listed."""
    jobs = registry(site)
    trial.expected_samples = min(site.options.jobs, 100)
    async with site.client() as client:
        await client.migrate()
        async with working(client, jobs, tasks=site.options.concurrency):
            await warm_up(site, client, jobs)
            with measured(trial, [client]):
                for _ in range(trial.expected_samples):
                    submitted = await client.enqueue(jobs.resolve("fail", 1), Task(), tenant="a")
                    while True:
                        failed = await client.jobs(tenant="a", states=[JobState.FAILED], limit=1)
                        if failed and failed[0].id == submitted.job_id:
                            break
                        await asyncio.sleep(0.001)
                    listed = time.monotonic() - site.started[submitted.job_id]
                    trial.add("from the failure to its listing", listed)
                    trial.completed_jobs += 1


@asynccontextmanager
async def worker_command(site: Site, name: str) -> AsyncIterator[asyncio.subprocess.Process]:
    """Run the installed worker command for the jobs that leave a trace."""
    environment = {
        **os.environ,
        "FAIRLANE_DATABASE_URL": site.url,
        "FAIRLANE_LEASE_SECONDS": str(site.options.lease_seconds),
        "FAIRLANE_POLL_SECONDS": str(site.options.poll_seconds),
    }
    process = await asyncio.create_subprocess_exec(
        Path(sys.executable).with_name("fairlane"),
        *("worker", "support.fault_jobs:jobs", "--name", name),
        cwd=TESTS,
        env=environment,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


async def until(condition: Callable[[], bool]) -> None:
    """Wait for something that another task or process is about to make true."""
    async with asyncio.timeout(60):
        while True:
            if condition():
                return
            await asyncio.sleep(0.001)


def _has_begun(trace: Path, job_id: str) -> bool:
    return bool(_begins(trace, job_id))


def _begins(trace: Path, job_id: str) -> list[float]:
    return [line.at for line in read_trace(trace) if (line.job_id, line.what) == (job_id, "begin")]
