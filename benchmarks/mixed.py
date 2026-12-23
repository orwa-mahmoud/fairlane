"""Replies, bulk work, exports and schedules at once, on shared or dedicated workers.

Both layouts get the same total of processor, memory, process slots and connections, and the
same arrivals. The bounds a run has to meet are computed from its configuration before it starts
and stored with the result.
"""

import asyncio
import multiprocessing
import random
import time
from collections.abc import Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final

from benchmarks.measure import Trial, measured, resident_mib
from benchmarks.workloads import Site
from fairlane import (
    Client,
    ComputeContext,
    JobContext,
    JobRegistry,
    JobState,
    Lane,
    Profile,
    Resources,
    WaitReason,
    Worker,
)
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.scheduling.roles import WorkerRole

jobs = JobRegistry()

LARGE_DELAY: Final = "large job start delay"
REPLY_DELAY: Final = "reply start delay"
REPLY_P95: Final = "p95 reply start delay"

REPLY_SECONDS: Final = 0.03
BULK_SECONDS: Final = 0.02
EXPORT_SECONDS: Final = 0.8
EXPORT_BLOCK_MIB: Final = 150
EXPORT: Final = Resources(cpu_millicores=1000, memory_mib=256, tasks=1, processes=1)
LARGE: Final = Resources(cpu_millicores=1600, memory_mib=900, tasks=1)
IMPOSSIBLE: Final = Resources(cpu_millicores=100, memory_mib=1_000_000, tasks=1)

REPLIES: Final = 300
EXPORTS: Final = 12
SCHEDULES: Final = 10
CONVERSATIONS: Final = 12
HOLD_SECONDS: Final = 3.0
ROUND_ALLOWANCE_SECONDS: Final = 0.1
"""Room for a few scheduling rounds and transactions, which take about 10 ms each when idle."""

TOTAL: Final = Resources(cpu_millicores=4000, memory_mib=4096, tasks=60, processes=2)


@dataclass
class Part:
    number: int


@jobs.job("reply", Part, lane=Lane.INTERACTIVE)
async def reply(context: JobContext, part: Part) -> None:
    await asyncio.sleep(REPLY_SECONDS)


@jobs.job("bulk", Part)
async def bulk(context: JobContext, part: Part) -> None:
    await asyncio.sleep(BULK_SECONDS)


@jobs.job("export", Part, lane=Lane.HEAVY, profile=Profile.COMPUTE, demand=EXPORT)
def export(context: ComputeContext, part: Part) -> int:
    """Hold real memory and keep a core busy."""
    block = bytearray(EXPORT_BLOCK_MIB * 1024 * 1024)
    block[::4096] = b"x" * len(block[::4096])
    ends_at = time.monotonic() + EXPORT_SECONDS
    rounds = 0
    while time.monotonic() < ends_at:
        rounds += 1
    return rounds


@jobs.job("large", Part, lane=Lane.HEAVY, demand=LARGE)
async def large(context: JobContext, part: Part) -> None:
    await asyncio.sleep(EXPORT_SECONDS)


@jobs.job("impossible", Part, lane=Lane.HEAVY, demand=IMPOSSIBLE)
async def impossible(context: JobContext, part: Part) -> None:
    raise AssertionError("This job can never start.")


def share(part: float) -> Resources:
    """Return a part of the total budget. Process slots are handed out by each layout."""
    return Resources(
        cpu_millicores=int(TOTAL.cpu_millicores * part),
        memory_mib=int(TOTAL.memory_mib * part),
        tasks=int(TOTAL.tasks * part),
    )


def budget(limit: Resources) -> WorkerBudget:
    return WorkerBudget(limit=limit, overhead=Resources(), headroom_percent=0)


def shared_roles() -> list[WorkerRole]:
    return [WorkerRole.shared(budget(TOTAL))]


def dedicated_roles() -> list[WorkerRole]:
    """Split the same total: a quarter each for replies and bulk work, half for heavy jobs."""
    heavy = share(0.5) + Resources(processes=TOTAL.processes)
    return [
        WorkerRole.dedicated(Lane.INTERACTIVE, budget(share(0.25))),
        WorkerRole.dedicated(Lane.STANDARD, budget(share(0.25))),
        WorkerRole.dedicated(Lane.HEAVY, budget(heavy)),
    ]


def bounds() -> dict[str, float]:
    """Derive what a run must achieve, in seconds.

    A reply finds a guaranteed slot or waits for one reply to end. The large job may wait until
    its hold begins and then for the longest running job.
    """
    return {
        REPLY_P95: REPLY_SECONDS + ROUND_ALLOWANCE_SECONDS,
        LARGE_DELAY: HOLD_SECONDS + EXPORT_SECONDS + 1.0,
    }


async def mixed(site: Site, trial: Trial, roles: Sequence[WorkerRole]) -> None:
    trial.bounds = bounds()
    trial.sample_counts = {
        REPLY_DELAY: REPLIES,
        LARGE_DELAY: 1,
        "export start delay": EXPORTS,
        "scheduled job start delay": SCHEDULES,
    }
    ahead = timedelta()

    def clock() -> datetime:
        return datetime.now(UTC) + ahead

    policy = SchedulingPolicy(hold_after_seconds=HOLD_SECONDS)
    async with AsyncExitStack() as stack:
        connections = max(2, site.options.pool_size * 3 // len(roles))
        clients = [
            await stack.enter_async_context(site.client(clock=clock, pool_size=connections))
            for _ in roles
        ]
        producer = await stack.enter_async_context(site.client(clock=clock, pool_size=3))
        await producer.migrate()
        workers = [
            Worker(client, jobs, role=role, policy=policy)
            for client, role in zip(clients, roles, strict=True)
        ]
        await _queue_bulk(site, producer)
        # Set the clock so that a minute turns, and all schedules run, during the measurement.
        # Nothing that was queued before this moment is timed.
        ahead = timedelta(seconds=(60 - time.time() % 60 - 4) % 60)
        for number in range(EXPORTS):
            await producer.enqueue(export, Part(number), tenant="bulk")
        await _add_schedules(producer)
        running = [asyncio.create_task(worker.run()) for worker in workers]
        sampling = asyncio.create_task(_sample_children(trial))
        try:
            with measured(trial, clients):
                await asyncio.sleep(1.5)
                await _drive(site, producer, trial)
        finally:
            sampling.cancel()
            for worker in workers:
                worker.stop()
            await asyncio.gather(*running)
    _judge(trial)


async def _queue_bulk(site: Site, client: Client) -> None:
    """Queue the bulk work first, so that everything else meets a busy system."""
    transaction = await site.database.begin()
    for number in range(site.options.queue_depth):
        await client.enqueue(
            bulk,
            Part(number),
            tenant="bulk",
            priority=100,
            connection=transaction.connection,
        )
    await transaction.commit()
    await transaction.close()


async def _add_schedules(client: Client) -> None:
    for number in range(SCHEDULES):
        await client.schedule(
            bulk,
            Part(number),
            name=f"schedule-{number}",
            tenant="scheduled",
            rule="* * * * *",
            zone="UTC",
        )


async def _drive(site: Site, client: Client, trial: Trial) -> None:
    """Send replies at random moments, then queue the large and the impossible job."""
    choose = random.Random(site.seed)
    replies = []
    large_job = stuck = None
    for number in range(REPLIES):
        if number == REPLIES // 10:
            large_job = await client.enqueue(large, Part(0), tenant="large")
            stuck = await client.enqueue(impossible, Part(0), tenant="large")
        conversation = choose.randrange(CONVERSATIONS)
        submitted = await client.enqueue(
            reply,
            Part(number),
            tenant=f"tenant-{conversation % 4}",
            ordering_key=f"conversation-{conversation}",
        )
        replies.append((f"tenant-{conversation % 4}", conversation, submitted.job_id))
        await asyncio.sleep(choose.expovariate(1 / 0.03))
    if large_job is None or stuck is None:
        raise AssertionError
    waited = await _finished(client, "large", large_job.job_id)
    trial.add(LARGE_DELAY, _start_delay(waited))

    explanation = await client.explain(stuck.job_id, tenant="large")
    if explanation.reason is not WaitReason.UNSCHEDULABLE:
        trial.problems.append(f"the impossible job was explained as {explanation.reason}")

    last_start: dict[int, Any] = {}
    for tenant, conversation, job_id in replies:
        job = await _finished(client, tenant, job_id)
        trial.add(REPLY_DELAY, _start_delay(job))
        started = job.started_at
        if conversation in last_start and started < last_start[conversation]:
            trial.problems.append(f"conversation {conversation} ran out of order")
        last_start[conversation] = started
    left = await client.jobs(tenant="bulk", states=[JobState.WAITING], kind="bulk", limit=1)
    trial.figures["bulk jobs still waiting after the replies"] = bool(left)
    if not left:
        trial.problems.append("the bulk work was gone before the replies ended")
    for definition, name, tenant in (
        (export, "export start delay", "bulk"),
        (bulk, "scheduled job start delay", "scheduled"),
    ):
        for job in await _all_finished(client, tenant, definition):
            trial.add(name, _start_delay(job))
    trial.completed_jobs = await _count_finished(client)


async def _finished(client: Client, tenant: str, job_id: str) -> Any:
    return await client.wait(job_id, tenant=tenant, timeout_seconds=120)


async def _all_finished(client: Client, tenant: str, definition: JobDefinition[Any, Any]) -> Any:
    listed = await client.jobs(tenant=tenant, kind=definition.options.kind, limit=500)
    return [await _finished(client, tenant, job.id) for job in listed]


async def _count_finished(client: Client) -> int:
    total = 0
    for tenant in ("bulk", "scheduled", "large", *(f"tenant-{n}" for n in range(4))):
        before = None
        while page := await client.jobs(
            tenant=tenant, states=[JobState.SUCCEEDED], before=before, limit=500
        ):
            total += len(page)
            before = page[-1].sequence
    return total


def _start_delay(job: Any) -> float:
    delay: float = (job.started_at - job.due_at).total_seconds()
    return delay


async def _sample_children(trial: Trial) -> None:
    """Compare what child processes really use with what their jobs reserve."""
    while True:
        for child in multiprocessing.active_children():
            if child.pid is not None:
                used = await asyncio.to_thread(resident_mib, child.pid)
                most = trial.figures.get("most memory of one export, MiB", 0.0)
                trial.figures["most memory of one export, MiB"] = max(float(most), used)
        trial.figures["memory one export reserves, MiB"] = EXPORT.memory_mib
        await asyncio.sleep(0.1)


def _judge(trial: Trial) -> None:
    """Compare the samples with the bounds that were set before the run."""
    replies = sorted(trial.samples.get(REPLY_DELAY, [float("inf")]))
    achieved = {
        REPLY_P95: replies[int(0.95 * len(replies)) - 1],
        LARGE_DELAY: max(trial.samples.get(LARGE_DELAY, [float("inf")])),
    }
    trial.figures |= {f"achieved {name}": value for name, value in achieved.items()}
    trial.missed_bounds = [
        f"{name}: {achieved[name]:.3f} s, allowed {limit:.3f} s"
        for name, limit in trial.bounds.items()
        if achieved[name] > limit
    ]


async def mixed_shared(site: Site, trial: Trial) -> None:
    """One worker serves every lane."""
    await mixed(site, trial, shared_roles())


async def mixed_dedicated(site: Site, trial: Trial) -> None:
    """One worker per lane, with the same total budget."""
    await mixed(site, trial, dedicated_roles())
