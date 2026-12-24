"""A limit for each tenant is about work in progress."""

import asyncio
from collections import Counter
from typing import Any

import pytest

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    JobState,
    SchedulingPolicy,
    TenantRule,
    Worker,
)
from support.jobs import Message
from support.workers import eventually, finished, own, running

ONE_AT_A_TIME = SchedulingPolicy(tenant_rule=TenantRule(jobs=1))


async def test_the_next_job_starts_while_the_end_of_the_last_one_is_stored(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    started: list[str] = []
    stored = asyncio.Event()
    settle = client.store.settle

    @jobs.job("work", Message)
    async def work(context: JobContext, payload: Message) -> None:
        started.append(payload.text)

    async def settle_slowly(*arguments: Any, **keywords: Any) -> Any:
        await stored.wait()
        return await settle(*arguments, **keywords)

    monkeypatch.setattr(client.store, "settle", settle_slowly)
    first = await client.enqueue(work, Message("a"), tenant="acme")
    second = await client.enqueue(work, Message("b"), tenant="acme")
    async with running(client, jobs, policy=ONE_AT_A_TIME):
        await eventually(lambda: started == ["a", "b"])
        unsaved = await client.get(first.job_id, tenant="acme")
        assert unsaved is not None
        assert unsaved.state is JobState.RUNNING
        stored.set()
        for job in (first, second):
            ended = await finished(client, job.job_id)
            assert (ended.state, ended.attempts) == (JobState.SUCCEEDED, 1)


async def test_two_workers_never_work_on_more_than_the_limit(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    at_work: Counter[str] = Counter()
    most: Counter[str] = Counter()
    settle = client.store.settle

    @jobs.job("work", Message)
    async def work(context: JobContext, payload: Message) -> None:
        at_work[payload.text] += 1
        most[payload.text] = max(most[payload.text], at_work[payload.text])
        await asyncio.sleep(0.01)
        at_work[payload.text] -= 1

    async def settle_later(*arguments: Any, **keywords: Any) -> Any:
        await asyncio.sleep(0.02)  # Ends pile up, so that many jobs are over and not yet stored.
        return await settle(*arguments, **keywords)

    monkeypatch.setattr(client.store, "settle", settle_later)
    policy = SchedulingPolicy(tenant_rule=TenantRule(jobs=2))
    tenants = ["acme", "globex"] * 20
    submitted = [await client.enqueue(work, Message(tenant), tenant=tenant) for tenant in tenants]
    other = Worker(client, jobs, settings=own(client, jobs_at_once=6), policy=policy)
    beside = asyncio.create_task(other.run())
    async with running(client, jobs, jobs_at_once=6, policy=policy):
        for job, tenant in zip(submitted, tenants, strict=True):
            await client.wait(job.job_id, tenant=tenant, timeout_seconds=30)
        other.stop()
        await beside
    assert most == {"acme": 2, "globex": 2}
