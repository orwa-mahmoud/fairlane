"""Why a job waits, as an operator in another process sees it."""

import asyncio
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    Lane,
    Resources,
    Settings,
    TenantRule,
    WaitReason,
    Worker,
)
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import JobStore
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.resources import Dimension
from fairlane.domain.workers import WorkerReport
from support.claims import claim_one
from support.clock import ManualClock
from support.databases import Database
from support.jobs import Message, reply
from support.workers import finished, until

STATED = Resources(cpu_millicores=50, memory_mib=32)
FULL = Resources(cpu_millicores=80, memory_mib=10)


def weighted(*, memory: int = 100, heavy: LaneRoom | None = None, **lanes: LaneRoom) -> Capacity:
    return Capacity(
        mode=Mode.WEIGHTED,
        total=Resources(cpu_millicores=100, memory_mib=memory),
        lanes={"standard": LaneRoom(), "heavy": heavy or LaneRoom()} | lanes,
    )


def of_jobs(most: int, *, compute: int | None = None) -> Capacity:
    return Capacity(
        mode=Mode.FIFO,
        total=Resources(tasks=2),
        lanes={"standard": LaneRoom(most=Resources(tasks=most)), "heavy": LaneRoom()},
        compute_most=None if compute is None else Resources(tasks=compute),
    )


IDLE = WorkerReport(
    name="idle",
    running=0,
    stopping=False,
    capacity=weighted(),
    used={},
    used_by_compute=Resources(),
    tenant_rule=TenantRule(),
    tenant_rules={},
    demands={("reply", 1): STATED},
)
KEPT_FOR_HEAVY: Mapping[str, Any] = {
    "capacity": weighted(heavy=LaneRoom(kept=Resources(cpu_millicores=40, memory_mib=10))),
    "used": {Lane.STANDARD: Resources(cpu_millicores=40, memory_mib=10)},
}
ONE_RUNS: Mapping[str, Any] = {"used": {Lane.STANDARD: Resources(tasks=1)}}
LANE_AND_WORKER_FULL: Mapping[str, Any] = {
    "capacity": of_jobs(1),
    "used": {Lane.STANDARD: Resources(tasks=1), Lane.HEAVY: Resources(tasks=1)},
}
NO_CALCULATIONS: Mapping[str, Any] = {
    "capacity": of_jobs(2, compute=0),
    "demands": {("reply", 1): Resources(processes=1)},
}
LARGER_THAN_SAVED: Mapping[str, Any] = {
    "demands": {("reply", 1): Resources(cpu_millicores=50, memory_mib=200)}
}


@pytest.mark.parametrize(
    ("changes", "reason", "short_of"),
    [
        ([], WaitReason.NO_WORKER, ()),
        ([{"stopping": True}], WaitReason.NO_WORKER, ()),
        ([{}], WaitReason.QUEUED, ()),
        ([{"used": {Lane.HEAVY: FULL}}], WaitReason.BUSY, (Dimension.CPU,)),
        ([{"used": {Lane.HEAVY: FULL}}, {}], WaitReason.QUEUED, ()),
        ([KEPT_FOR_HEAVY], WaitReason.PROTECTED, (Dimension.CPU,)),
        ([{**ONE_RUNS, "capacity": of_jobs(1)}], WaitReason.LANE_LIMIT, (Dimension.TASKS,)),
        ([LANE_AND_WORKER_FULL], WaitReason.LANE_LIMIT, (Dimension.TASKS,)),
        ([{**ONE_RUNS, "capacity": of_jobs(2)}], WaitReason.QUEUED, ()),
        ([NO_CALCULATIONS], WaitReason.UNSCHEDULABLE, (Dimension.TASKS,)),
        ([LARGER_THAN_SAVED], WaitReason.UNSCHEDULABLE, (Dimension.MEMORY,)),
        ([{**LARGER_THAN_SAVED, "capacity": of_jobs(0)}], WaitReason.UNSERVED_LANE, ()),
        ([{"capacity": of_jobs(0)}], WaitReason.UNSERVED_LANE, ()),
        ([{"demands": {("reply", 2): STATED}}], WaitReason.NO_HANDLER, ()),
        (
            [{"capacity": weighted(memory=8)}],
            WaitReason.UNSCHEDULABLE,
            (Dimension.MEMORY,),
        ),
    ],
)
async def test_worker_reports_explain_the_wait(
    client: Client,
    changes: list[dict[str, Any]],
    reason: WaitReason,
    short_of: tuple[Dimension, ...],
) -> None:
    submission = JobSubmission(tenant="acme", kind="reply", payload="{}", demand=STATED)
    submitted = await client.store.enqueue(submission)
    for number, change in enumerate(changes):
        report = replace(IDLE, name=f"worker-{number}", **change)
        await client.store.report_worker(report, next_in_seconds=60)
    explanation = await client.explain(submitted.job_id, tenant="acme")
    assert (explanation.reason, explanation.short_of) == (reason, short_of)


async def test_rules_that_need_no_worker_are_explained_first(client: Client) -> None:
    due = datetime.now(UTC) + timedelta(hours=1)
    later = await client.enqueue(reply, Message("a"), tenant="acme", due_at=due)
    delayed = await client.explain(later.job_id, tenant="acme")
    assert (delayed.reason, delayed.starts_after) == (WaitReason.DELAYED, due)
    first = await client.enqueue(reply, Message("a"), tenant="acme", ordering_key="chat")
    second = await client.enqueue(reply, Message("a"), tenant="acme", ordering_key="chat")
    blocked = await client.explain(second.job_id, tenant="acme")
    assert (blocked.reason, blocked.blocked_by) == (WaitReason.ORDERING, first.job_id)


async def test_tenant_limit_is_explained_without_naming_others(client: Client) -> None:
    for tenant in ("acme", "globex"):
        submitted = await client.enqueue(reply, Message("a"), tenant=tenant)
        assert await claim_one(client.store, submitted.job_id)
    await client.store.report_worker(
        replace(IDLE, tenant_rule=TenantRule(lanes={"standard": 1})), next_in_seconds=60
    )
    waiting = await client.enqueue(reply, Message("a"), tenant="acme")
    explanation = await client.explain(waiting.job_id, tenant="acme")
    assert explanation.reason is WaitReason.TENANT_LIMIT
    assert "globex" not in repr(explanation)
    other = await client.enqueue(reply, Message("a"), tenant="initech")
    assert (await client.explain(other.job_id, tenant="initech")).reason is WaitReason.QUEUED


async def test_limit_of_work_without_a_tenant_is_explained_as_such(client: Client) -> None:
    submitted = await client.enqueue(reply, Message("a"))
    assert await claim_one(client.store, submitted.job_id)
    await client.store.report_worker(
        replace(IDLE, tenant_rule=TenantRule(jobs=1)), next_in_seconds=60
    )
    waiting = await client.enqueue(reply, Message("a"))
    explanation = await client.explain(waiting.job_id)
    assert explanation.reason is WaitReason.TENANT_LIMIT
    assert "its tenant" not in explanation.summary.lower()


async def test_reason_clears_once_a_large_enough_worker_starts(database: Database) -> None:
    settings = Settings(poll_seconds=0.02, report_seconds=0.05)
    small, large = (
        replace(settings, cpu_millicores=1000, memory_mib=memory) for memory in (8, 800)
    )
    jobs = JobRegistry()

    @jobs.job("work", Message, cpu_millicores=50, memory_mib=32)
    async def work(context: JobContext, payload: Message) -> None: ...

    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        submitted = await client.enqueue(work, Message("a"), tenant="acme")

        async def is_too_large() -> bool:
            explanation = await client.explain(submitted.job_id, tenant="acme")
            return explanation.reason is WaitReason.UNSCHEDULABLE

        workers = [Worker(client, jobs, settings=small)]
        tasks = [asyncio.create_task(workers[0].run())]
        await until(is_too_large)
        workers.append(Worker(client, jobs, settings=large))
        tasks.append(asyncio.create_task(workers[1].run()))
        await finished(client, submitted.job_id)
        explanation = await client.explain(submitted.job_id, tenant="acme")
        assert (explanation.reason, explanation.summary) == (None, "The job is succeeded.")
        for worker in workers:
            worker.stop()
        await asyncio.gather(*tasks)


async def test_a_job_whose_time_has_passed_says_that_no_worker_runs(
    store: JobStore, clock: ManualClock
) -> None:
    client = Client(store, Settings())
    due_at = clock.now + timedelta(hours=1)
    submitted = await client.enqueue(reply, Message("hi"), due_at=due_at)
    assert (await client.explain(submitted.job_id)).reason is WaitReason.DELAYED
    clock.advance(2 * 3600)
    explanation = await client.explain(submitted.job_id)
    assert (explanation.reason, explanation.starts_after) == (WaitReason.NO_WORKER, None)
