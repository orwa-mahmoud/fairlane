"""What a tenant gets, with several workers on one queue."""

import asyncio
import logging
from collections import Counter
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from types import MappingProxyType
from typing import Any

import pytest

from fairlane import (
    Client,
    JobContext,
    JobRegistry,
    SchedulingPolicy,
    TenantRule,
    WaitReason,
    Worker,
)
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.scheduling.resources import Dimension, Resources
from fairlane.domain.scheduling.tenants import TenantRules
from fairlane.domain.workers import WorkerReport
from fairlane.errors import ConfigurationError
from support.databases import Database
from support.jobs import Message
from support.workers import eventually, until

BY_NUMBER: Mapping[str, Any] = {"lanes": "replies,reports"}
BY_SIZE: Mapping[str, Any] = {
    **BY_NUMBER,
    "jobs_at_once": None,
    "cpu_millicores": 4000,
    "memory_mib": 4000,
}


class Site:
    """Jobs of three lanes and two sizes, which run until they are let go."""

    def __init__(self) -> None:
        self.jobs = JobRegistry()
        self.running: Counter[str | None] = Counter()
        self.started: list[str | None] = []
        self.gates: dict[str | None, asyncio.Semaphore] = {}
        for kind, lane, size in (
            ("reply", "replies", 100),
            ("report", "reports", 100),
            ("plain", "standard", 100),
            ("large", "standard", 1500),
        ):
            self.jobs.job(kind, Message, lane=lane, cpu_millicores=size, memory_mib=size)(
                self._work
            )

    async def _work(self, context: JobContext, payload: Message) -> None:
        tenant = context.tenant
        self.running[tenant] += 1
        self.started.append(tenant)
        try:
            await self.gates.setdefault(tenant, asyncio.Semaphore(0)).acquire()
        finally:
            self.running[tenant] -= 1

    def end(self, tenant: str | None, number: int = 1) -> None:
        for _ in range(number):
            self.gates[tenant].release()


async def submit(
    client: Client, kind: str, tenant: str | None, number: int = 1, *, priority: int = 0
) -> list[str]:
    job = JobSubmission(
        tenant=tenant,
        priority=priority,
        kind=kind,
        payload='{"text": "a"}',
        lane={"reply": "replies", "report": "reports"}.get(kind, "standard"),
        demand=Resources(cpu_millicores=1500, memory_mib=1500)
        if kind == "large"
        else Resources(cpu_millicores=100, memory_mib=100),
    )
    return [(await client.store.enqueue(job)).job_id for _ in range(number)]


@asynccontextmanager
async def two_workers(
    client: Client,
    site: Site,
    rule: TenantRules,
    *,
    hold_after_seconds: float = 0.3,
    **settings: Any,
) -> AsyncIterator[None]:
    """Run two workers and stop them in the middle of what they do."""
    chosen = replace(client.settings, report_seconds=0.05, **settings)
    policy = SchedulingPolicy(tenant_rule=rule, hold_after_seconds=hold_after_seconds)
    workers = [Worker(client, site.jobs, settings=chosen, policy=policy) for _ in range(2)]
    tasks = [asyncio.create_task(worker.run()) for worker in workers]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task


async def stays(condition: Callable[[], bool]) -> None:
    """Wait until something is true, and make sure that further looks do not change it."""
    await eventually(condition)
    for _ in range(10):
        await asyncio.sleep(0.03)
        assert condition()


@pytest.mark.parametrize("mode", [BY_NUMBER, BY_SIZE])
async def test_a_number_of_jobs_holds_over_all_lanes_together(
    client: Client, mode: Mapping[str, Any]
) -> None:
    site = Site()
    for kind in ("reply", "report", "plain"):
        await submit(client, kind, "acme", 8)
        await submit(client, kind, None, 4)
    async with two_workers(client, site, TenantRule(jobs=5), **mode):
        await stays(lambda: site.running == {"acme": 5, None: 5})
        site.end("acme", 2)
        await stays(lambda: site.running["acme"] == 5 and len(site.started) == 12)


async def test_a_lane_keeps_a_limit_of_its_own(client: Client) -> None:
    site = Site()
    await submit(client, "report", "acme", 5)
    await submit(client, "plain", "acme", 5)
    async with two_workers(client, site, TenantRule(jobs=4, lanes={"reports": 1}), **BY_NUMBER):
        await stays(lambda: site.running["acme"] == 4)
        counted = await client.store.running_of("acme")
        assert {lane: held.tasks for lane, held in counted.items()} == {"reports": 1, "standard": 3}


@pytest.mark.parametrize("mode", [BY_NUMBER, BY_SIZE])
async def test_plans_limit_their_tenants_and_others_use_the_rest(
    client: Client, mode: Mapping[str, Any]
) -> None:
    """The long lines of the first two tenants stand in front of the third one."""
    site = Site()
    plans = {"free": TenantRule(jobs=2), "pro": TenantRule(jobs=6, weight=10)}
    for tenant in ("free", "pro"):
        await submit(client, "plain", tenant, 80)
    await submit(client, "plain", None, 30)
    places = {"jobs_at_once": 10} if mode is BY_NUMBER else {"cpu_millicores": 1000}
    async with two_workers(
        client, site, lambda tenant: plans.get(tenant or "", TenantRule()), **{**mode, **places}
    ):
        await stays(lambda: site.running == {"free": 2, "pro": 6, None: 12})


async def test_a_job_of_low_priority_does_not_hide_the_tenants_behind_a_long_line(
    client: Client,
) -> None:
    site = Site()
    await submit(client, "plain", "large", 80)
    await submit(client, "plain", "large", priority=-100)
    await submit(client, "plain", "small")
    async with two_workers(client, site, TenantRule(jobs=1), **BY_NUMBER, jobs_at_once=4):
        await stays(lambda: site.running == {"large": 1, "small": 1})


@pytest.mark.parametrize("tenants", [1, 110])
async def test_large_jobs_without_room_hide_no_small_one(client: Client, tenants: int) -> None:
    """The place that they leave free is for whatever fits it, however long their line is."""
    site = Site()
    for number in range(110):
        await submit(client, "large", f"tenant-{number % tenants:03}")
    await submit(client, "plain", f"tenant-{tenants - 1:03}")
    await submit(client, "plain", "last")
    async with two_workers(client, site, TenantRule(), hold_after_seconds=60, **BY_SIZE):
        await stays(lambda: site.running["last"] == 1 and len(site.started) == 6)


async def test_tenants_with_work_for_other_workers_only_hide_nobody(client: Client) -> None:
    site = Site()
    for number in range(60):
        await submit(client, "of another application", f"tenant-{number:02}")
    await submit(client, "plain", "zeta")
    async with two_workers(client, site, TenantRule(), **BY_SIZE):
        await eventually(lambda: site.running["zeta"] == 1)


@pytest.mark.engine("postgres", "mysql", "sqlserver")
async def test_open_submission_in_a_new_lane_holds_up_no_limited_work(
    client: Client, database: Database
) -> None:
    site = Site()
    await submit(client, "plain", "acme")
    await submit(client, "plain", "other")
    transaction = await database.begin()
    await client.enqueue(
        site.jobs.resolve("report", 1),
        Message("a"),
        tenant="acme",
        connection=transaction.connection,
    )
    async with two_workers(client, site, TenantRule(jobs=5), **BY_NUMBER):
        try:
            await eventually(lambda: site.running == {"acme": 1, "other": 1})
        finally:
            await transaction.rollback()
            await transaction.close()


async def test_stated_cpu_never_adds_up_to_more_than_the_tenant_may_use(client: Client) -> None:
    site = Site()
    rule = TenantRule(cpu_millicores=2000, memory_mib=3000)
    await submit(client, "plain", "acme", 12)
    async with two_workers(client, site, rule, **BY_SIZE):
        await eventually(lambda: site.running["acme"] == 12)
        [large] = await submit(client, "large", "acme")
        await submit(client, "plain", "acme", 30)
        explanation = await client.explain(large, tenant="acme")
        assert explanation.reason is WaitReason.TENANT_LIMIT
        assert Dimension.CPU in explanation.short_of
        # Small jobs do not pass the large one for ever.
        for _ in range(200):
            site.end("acme")
            await asyncio.sleep(0.01)
            job = await client.get(large, tenant="acme")
            assert job is not None
            if job.started_at:
                break
            assert site.running["acme"] <= 20, "Small jobs state 100 each."
        else:
            pytest.fail("The large job did not start.")


async def test_what_a_running_job_counts_is_what_its_handler_states(client: Client) -> None:
    """The jobs were stored by a process that did not know their size."""
    site = Site()
    for _ in range(3):
        await client.store.enqueue(
            JobSubmission(tenant="acme", kind="large", payload='{"text":""}')
        )
    async with two_workers(client, site, TenantRule(cpu_millicores=2000), **BY_SIZE):
        await stays(lambda: site.running["acme"] == 1)
        counted = await client.store.running_of("acme")
        assert counted["standard"] == Resources(cpu_millicores=1500, memory_mib=1500, tasks=1)


async def test_a_job_larger_than_its_tenant_may_use_is_explained_and_hides_nothing(
    client: Client,
) -> None:
    site = Site()
    large = await submit(client, "large", "acme", 20)
    await submit(client, "plain", "acme", 3)
    rule = TenantRule(cpu_millicores=1000)
    async with two_workers(client, site, lambda _: rule, **BY_SIZE):
        await stays(lambda: site.running["acme"] == 3)

        async def is_explained() -> bool:
            explanation = await client.explain(large[0], tenant="acme")
            return explanation.reason is WaitReason.OVER_TENANT_LIMIT and explanation.short_of == (
                Dimension.CPU,
            )

        await until(is_explained)


async def test_a_limit_stays_the_reason_while_the_worker_looks_at_the_queue(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rules are asked for again in each look, and a report may be written in the middle."""
    site, looking, reported = Site(), Counter[str](), set[str]()
    report = client.store.report_worker

    async def never_ready(*_: Any, **__: Any) -> Any:
        looking["workers"] += 1
        await asyncio.Event().wait()

    async def report_worker(said: WorkerReport, **_: Any) -> None:
        both_look = looking["workers"] == 2
        await report(said, next_in_seconds=60)  # Counts until the question below is answered.
        if both_look:
            reported.add(said.name)

    async with two_workers(client, site, lambda _: TenantRule(jobs=1), **BY_NUMBER):
        submitted = await submit(client, "plain", "acme", 2)
        await eventually(lambda: site.running["acme"] == 1)
        monkeypatch.setattr(client.store, "ready", never_ready)
        monkeypatch.setattr(client.store, "report_worker", report_worker)
        await eventually(lambda: len(reported) == 2)
        # Either job may have started first, because two workers took them.
        reasons = [(await client.explain(each, tenant="acme")).reason for each in submitted]
    assert Counter(reasons) == {None: 1, WaitReason.TENANT_LIMIT: 1}


async def test_a_new_plan_counts_from_the_next_start(client: Client) -> None:
    site = Site()
    plan = {"acme": TenantRule(jobs=4)}
    await submit(client, "plain", "acme", 20)
    async with two_workers(client, site, lambda _: plan["acme"], **BY_NUMBER):
        await stays(lambda: site.running["acme"] == 4)
        plan["acme"] = TenantRule(jobs=2)
        await stays(lambda: site.running["acme"] == 4)
        site.end("acme", 3)
        await stays(lambda: site.running["acme"] == 2 and len(site.started) == 5)
        plan["acme"] = TenantRule(jobs=6)
        await stays(lambda: site.running["acme"] == 6)


async def test_a_plan_that_cannot_be_changed_is_reported(client: Client) -> None:
    site = Site()
    plan = TenantRule(lanes=MappingProxyType({"replies": 1}))

    async def is_reported() -> bool:
        workers = await client.workers()
        return any(worker.report.tenant_rules.get("acme") == plan for worker in workers)

    async with two_workers(client, site, lambda _: plan, **BY_NUMBER):
        await submit(client, "reply", "acme", 2)
        await until(is_reported)


@pytest.mark.parametrize("mode", [BY_NUMBER, BY_SIZE])
async def test_a_tenant_whose_rule_fails_waits_and_the_others_go_on(
    client: Client, mode: Mapping[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    site = Site()
    plans = {"known": TenantRule(jobs=3)}
    [lost, *_] = await submit(client, "plain", "unknown", 80)
    await submit(client, "plain", "known", 5)
    with caplog.at_level(logging.INFO, logger="fairlane.worker"):
        async with two_workers(client, site, lambda tenant: plans[str(tenant)], **mode):
            await stays(lambda: site.running == {"known": 3})

            async def is_explained() -> bool:
                explanation = await client.explain(lost, tenant="unknown")
                return explanation.reason is WaitReason.TENANT_RULE_FAILED

            await until(is_explained)
            errors = [record for record in caplog.records if record.levelno == logging.ERROR]
            assert len(errors) == 2, "Each worker says it once."
            assert errors[0].exc_info is not None
            plans["unknown"] = TenantRule(jobs=1)
            await stays(lambda: site.running == {"known": 3, "unknown": 1})


async def test_small_tenant_gets_the_next_place_of_a_large_one(client: Client) -> None:
    site = Site()
    weights = {"large": 50, "small": 2}
    await submit(client, "plain", "large", 40)
    settings = {**BY_SIZE, "cpu_millicores": 500}
    async with two_workers(
        client, site, lambda tenant: TenantRule(weight=weights[str(tenant)]), **settings
    ):
        await stays(lambda: site.running["large"] == 10)
        await submit(client, "plain", "small")
        site.end("large")
        await eventually(lambda: site.running["small"] == 1)
        assert site.started == ["large"] * 10 + ["small"]


def test_a_rule_that_cannot_be_kept_is_refused(client: Client) -> None:
    with pytest.raises(ConfigurationError, match="FAIRLANE_CPU_MILLICORES"):
        Worker(
            client,
            Site().jobs,
            settings=replace(client.settings, lanes="replies,reports"),
            policy=SchedulingPolicy(tenant_rule=TenantRule(cpu_millicores=2000)),
        )


@pytest.mark.parametrize(
    "wrong", [{"jobs": 0}, {"weight": 0}, {"lanes": {"reports": -1}}, {"memory_mib": 1.5}]
)
def test_a_limit_that_would_let_nothing_run_is_refused(wrong: dict[str, Any]) -> None:
    with pytest.raises(ConfigurationError, match="at least 1"):
        TenantRule(**wrong)
