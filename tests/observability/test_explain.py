"""Why a job waits, as an operator in another process sees it."""

import asyncio
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fairlane import Client, Lane, Resources, Settings, WaitReason, Worker
from fairlane.domain.scheduling.budget import WorkerBudget
from fairlane.domain.scheduling.resources import Dimension
from fairlane.domain.scheduling.roles import WorkerRole
from fairlane.domain.workers import WorkerReport
from support.claims import claim_one
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import finished, until

ROOM = Resources(cpu_millicores=100, memory_mib=100, tasks=2)
FULL = Resources(cpu_millicores=80, memory_mib=10, tasks=1)
IDLE = WorkerReport(
    name="idle",
    role="shared",
    running=0,
    stopping=False,
    usable=ROOM,
    guarantees={Lane.STANDARD: Resources(), Lane.HEAVY: Resources()},
    used={},
    tenant_limits={},
    kinds=[("reply", 1)],
)
HEAVY_GUARANTEE: Mapping[str, Any] = {
    "guarantees": {
        Lane.STANDARD: Resources(),
        Lane.HEAVY: Resources(cpu_millicores=40, memory_mib=10, tasks=1),
    },
    "used": {Lane.STANDARD: Resources(cpu_millicores=40, memory_mib=10, tasks=1)},
}


@pytest.mark.parametrize(
    ("changes", "reason", "short_of"),
    [
        ([], WaitReason.NO_WORKER, ()),
        ([{"stopping": True}], WaitReason.NO_WORKER, ()),
        ([{}], WaitReason.QUEUED, ()),
        ([{"used": {Lane.HEAVY: FULL}}], WaitReason.BUSY, (Dimension.CPU,)),
        ([{"used": {Lane.HEAVY: FULL}}, {}], WaitReason.QUEUED, ()),
        ([HEAVY_GUARANTEE], WaitReason.PROTECTED, (Dimension.CPU, Dimension.TASKS)),
        ([{"guarantees": {Lane.HEAVY: Resources()}}], WaitReason.UNSERVED_LANE, ()),
        ([{"kinds": [("reply", 2)]}], WaitReason.NO_HANDLER, ()),
        (
            [{"usable": Resources(cpu_millicores=200, memory_mib=8, tasks=1)}],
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
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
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
        replace(IDLE, tenant_limits={Lane.STANDARD: 1}), next_in_seconds=60
    )
    waiting = await client.enqueue(reply, Message("a"), tenant="acme")
    explanation = await client.explain(waiting.job_id, tenant="acme")
    assert explanation.reason is WaitReason.TENANT_LIMIT
    assert "globex" not in repr(explanation)
    other = await client.enqueue(reply, Message("a"), tenant="initech")
    assert (await client.explain(other.job_id, tenant="initech")).reason is WaitReason.QUEUED


async def test_reason_clears_once_a_large_enough_worker_starts(database: Database) -> None:
    settings = Settings(poll_seconds=0.02, report_seconds=0.05)
    small, large = (
        WorkerRole.dedicated(
            Lane.STANDARD,
            WorkerBudget(
                limit=Resources(cpu_millicores=1000, memory_mib=memory, tasks=4),
                overhead=Resources(),
                headroom_percent=0,
            ),
        )
        for memory in (8, 800)
    )
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        submitted = await client.enqueue(reply, Message("a"), tenant="acme")

        async def is_too_large() -> bool:
            explanation = await client.explain(submitted.job_id, tenant="acme")
            return explanation.reason is WaitReason.UNSCHEDULABLE

        workers = [Worker(client, registry, role=small)]
        tasks = [asyncio.create_task(workers[0].run())]
        await until(is_too_large)
        workers.append(Worker(client, registry, role=large))
        tasks.append(asyncio.create_task(workers[1].run()))
        await finished(client, submitted.job_id)
        explanation = await client.explain(submitted.job_id, tenant="acme")
        assert (explanation.reason, explanation.summary) == (None, "The job is succeeded.")
        for worker in workers:
            worker.stop()
        await asyncio.gather(*tasks)
