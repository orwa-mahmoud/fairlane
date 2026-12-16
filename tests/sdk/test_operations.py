"""Operator calls that application code can make."""

import logging

import pytest

from fairlane import Client, WorkerHealth
from fairlane.domain.jobs.entities import Lane
from fairlane.domain.jobs.ports import JobStore
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.workers import WorkerReport
from fairlane.errors import InvalidJobError, JobNotFoundError
from support.clock import ManualClock
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import running, until


async def test_silent_worker_is_reported_as_lost_and_later_forgotten(
    store: JobStore, clock: ManualClock
) -> None:
    room = Resources(cpu_millicores=100, memory_mib=100, tasks=2)

    def report(name: str) -> WorkerReport:
        return WorkerReport(
            name=name,
            role="shared",
            running=0,
            stopping=False,
            usable=room,
            guarantees={Lane.STANDARD: Resources()},
            used={},
            tenant_limits={},
            kinds=[],
        )

    await store.report_worker(report("old"), next_in_seconds=10)
    clock.advance(31)
    await store.report_worker(report("new"), next_in_seconds=10)
    health = {worker.report.name: worker.health for worker in await store.workers()}
    assert health == {"old": WorkerHealth.LOST, "new": WorkerHealth.RUNNING}
    clock.advance(86_401)
    await store.report_worker(report("newest"), next_in_seconds=10)
    assert "old" not in {worker.report.name for worker in await store.workers()}


async def test_operator_actions_are_audited_with_their_correlation(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    submitted = await client.enqueue(
        reply, Message("private"), tenant="acme", correlation_id="request-7"
    )
    with caplog.at_level(logging.INFO, "fairlane.audit"):
        await client.cancel(submitted.job_id, tenant="acme", actor="orla")
    (record,) = caplog.records
    for part in ("orla", submitted.job_id, "acme", "request-7"):
        assert part in record.getMessage()


async def test_waiting_reports_missing_jobs_and_gives_up_on_time(client: Client) -> None:
    with pytest.raises(JobNotFoundError):
        await client.wait("no-such-job", tenant="acme")
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    with pytest.raises(TimeoutError):
        await client.wait(submitted.job_id, tenant="acme", timeout_seconds=0.05)
    with pytest.raises(InvalidJobError):
        await client.jobs(tenant="acme", limit=0)


async def test_two_workers_share_one_client(client: Client, database: Database) -> None:
    async with running(client, registry) as first, running(client, registry) as second:

        async def both_are_listed() -> bool:
            listed = {worker.report.name for worker in await client.workers()}
            return listed == {first.name, second.name}

        await until(both_are_listed)
    assert await client.workers() == []
