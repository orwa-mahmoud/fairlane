"""Choosing the size of a worker from what the queue and the workers observed."""

import asyncio
import json
from pathlib import Path

import pytest

from fairlane import Client, JobContext, JobRegistry, Worker
from fairlane.cli.main import main
from fairlane.domain.scheduling.queue_limit import limit_text
from fairlane.domain.scheduling.seen import FEW_ATTEMPTS, oldest_wait
from fairlane.domain.scheduling.sizing import report_of
from fairlane.errors import ConfigurationError
from fairlane.sdk.capacity import demand_document, demand_of_document
from support.compute_jobs import Order, inspect
from support.compute_jobs import jobs as compute_jobs
from support.databases import Database
from support.workers import finished, own, running, until

jobs = JobRegistry()
wide_jobs = JobRegistry()


@jobs.job("quick", Order)
async def quick(context: JobContext, order: Order) -> int:
    return order.number


@wide_jobs.job("wide", Order, cpu_millicores=100, memory_mib=200)
async def wide(context: JobContext, order: Order) -> int:
    return order.number


async def test_sparse_attempts_show_a_range_instead_of_a_typical_time(client: Client) -> None:
    async with running(client, jobs, jobs_at_once=4):
        for number in range(3):
            submitted = await client.enqueue(quick, Order(number))
            await finished(client, submitted.job_id, tenant=None)
        report = await client.capacity()
    kind = next(item for item in report.demand.kinds if item.kind == "quick")
    assert kind.attempts == 3
    assert kind.too_few
    assert kind.running.typical is None
    assert kind.running.shortest <= kind.running.longest
    assert report.suggestion.too_few
    assert report.suggestion.jobs_at_once is None


async def test_enough_attempts_give_a_typical_time_and_a_size(client: Client) -> None:
    async with running(client, jobs, jobs_at_once=8):
        for number in range(FEW_ATTEMPTS):
            submitted = await client.enqueue(quick, Order(number))
            await finished(client, submitted.job_id, tenant=None)
        report = await client.capacity()
    kind = next(item for item in report.demand.kinds if item.kind == "quick")
    assert not kind.too_few
    assert kind.running.typical is not None
    assert kind.compute is False
    assert report.suggestion.jobs_at_once is not None
    assert report.suggestion.cpu_millicores is None
    assert report.demand.window_starts_at < report.demand.window_ends_at


async def test_a_size_that_cannot_hold_a_job_is_refused_by_name(client: Client) -> None:
    async with running(
        client,
        wide_jobs,
        jobs_at_once=None,
        cpu_millicores=1000,
        memory_mib=1024,
    ):
        submitted = await client.enqueue(wide, Order(1))
        await finished(client, submitted.job_id, tenant=None)
        with pytest.raises(ConfigurationError, match="wide"):
            await client.capacity(cpu_millicores=50, memory_mib=50)
        report = await client.capacity(cpu_millicores=1000, memory_mib=1024)
    assert report.workers
    assert report.workers[0].left.cpu_millicores == 1000


async def test_full_workers_are_named_as_the_limit(client: Client, database: Database) -> None:
    hold = asyncio.Event()
    held_jobs = JobRegistry()

    @held_jobs.job("held-now", Order)
    async def held_now(context: JobContext, order: Order) -> int:
        await hold.wait()
        return order.number

    worker = Worker(
        client,
        held_jobs,
        settings=own(client, jobs_at_once=1, report_seconds=0.05),
        name="only",
    )
    task = asyncio.create_task(worker.run())
    try:
        await until(lambda: _has_worker(client))
        first = await client.enqueue(held_now, Order(1))
        second = await client.enqueue(held_now, Order(2))
        third = await client.enqueue(held_now, Order(3))

        async def saturated() -> bool:
            seen = await client.capacity()
            workers = await client.workers()
            return seen.demand.waiting_jobs >= 2 and any(
                item.report.running == 1 for item in workers
            )

        await until(saturated)
        report = await client.capacity()
        bottleneck = limit_text(report.limit)
        assert report.demand.waiting_jobs >= 2
        assert report.limit.kind == "held-now"
        assert report.limit.reason.value == "full_jobs"
        assert "held-now" in bottleneck
        assert "full" in bottleneck
        room = await client.capacity(jobs_at_once=4)
        room_text = limit_text(room.limit)
        assert room.workers[0].left.tasks >= 1
        assert "full" not in room_text
        assert "held-now" in room_text
        assert await asyncio.to_thread(main, ["--database", database.url, "capacity"]) == 0
        hold.set()
        await finished(client, first.job_id, tenant=None)
        await finished(client, second.job_id, tenant=None)
        await finished(client, third.job_id, tenant=None)
    finally:
        hold.set()
        worker.stop()
        await task


async def test_capacity_record_says_when_the_file_cannot_be_written(
    client: Client, database: Database, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "demand.json"
    path.mkdir()
    code = await asyncio.to_thread(
        main, ["--database", database.url, "capacity", "--record", str(path)]
    )
    err = capsys.readouterr().err
    assert code == 2
    assert "Traceback" not in err
    assert path.name in err


async def test_record_and_replay_keep_kinds_and_leave_out_private_data(
    client: Client, database: Database, tmp_path: Path
) -> None:
    async with running(client, jobs, jobs_at_once=2):
        submitted = await client.enqueue(quick, Order(7), tenant="acme")
        await finished(client, submitted.job_id, tenant="acme")
        path = tmp_path / "demand.json"
        assert (
            await asyncio.to_thread(
                main, ["--database", database.url, "capacity", "--record", str(path)]
            )
            == 0
        )
        live = await client.capacity()
    recorded = path.read_text()
    assert "acme" not in recorded
    assert submitted.job_id not in recorded
    document = json.loads(recorded)
    replayed = report_of(demand_of_document(document))
    assert replayed.demand.attempts == live.demand.attempts
    assert replayed.demand.kinds[0].kind == "quick"
    assert "attempts" not in document
    assert "tenant" not in recorded
    assert "payload" not in recorded
    assert live.demand.kinds[0].kind == "quick"
    assert demand_document(live.demand)["kinds"][0]["kind"] == "quick"
    assert main(["capacity", "--replay", str(path)]) == 0


async def test_an_older_worker_report_is_still_read(client: Client, database: Database) -> None:
    async with running(client, jobs, jobs_at_once=1):
        await until(lambda: _has_worker(client))
        stored = (await client.workers())[0]
        assert stored.report.connections is not None
        await _replace_worker_report(database)
        report = await client.capacity()
        worker = report.workers[0]
        assert worker.connections is None
        assert worker.process_cpu_seconds is None


async def test_a_calculation_job_reports_child_cpu_and_memory(client: Client) -> None:
    async with running(client, compute_jobs, jobs_at_once=2):
        submitted = await client.enqueue(inspect, Order(1))
        await finished(client, submitted.job_id, tenant=None)
        await until(lambda: _compute_seen(client))
        report = await client.capacity()
        stored = (await client.workers())[0]
        kind = next(item for item in report.demand.kinds if item.kind == "inspect")
        assert kind.compute
        assert kind.child_cpu is not None
        assert kind.child_memory_mib is not None
        assert kind.child_memory_mib >= 1
        worker = report.workers[0]
        assert worker.process_cpu_seconds is not None
        assert stored.report.compute["inspect"].memory_peak_mib >= 1
        assert stored.report.compute["inspect"].attempts >= 1


async def test_a_retry_whose_time_has_come_counts_as_waiting(
    client: Client, database: Database
) -> None:
    await client.enqueue(quick, Order(1))
    stored = await database.begin()
    try:
        await stored.run(
            "UPDATE fairlane_jobs SET state = 'retrying', due_at = 1 WHERE kind = 'quick'"
        )
        await stored.commit()
    finally:
        await stored.close()
    report = await client.capacity()
    oldest = oldest_wait(report.demand.waiting)
    assert report.demand.waiting_jobs >= 1
    assert oldest is not None
    assert oldest.kind == "quick"


async def _has_worker(client: Client) -> bool:
    return bool(await client.workers())


async def _compute_seen(client: Client) -> bool:
    workers = await client.workers()
    return bool(workers and workers[0].report.compute)


async def _replace_worker_report(database: Database) -> None:
    stored = await database.begin()
    try:
        await stored.run(
            "UPDATE fairlane_workers SET report = '"
            '{"running":0,"stopping":false,"capacity":{"mode":"fifo",'
            '"total":{"cpu_millicores":0,"memory_mib":0,"tasks":1,"processes":0},'
            '"lanes":{"interactive":{"kept":{"cpu_millicores":0,"memory_mib":0,'
            '"tasks":0,"processes":0},"most":null},"standard":{"kept":{'
            '"cpu_millicores":0,"memory_mib":0,"tasks":0,"processes":0},"most":null},'
            '"heavy":{"kept":{"cpu_millicores":0,"memory_mib":0,"tasks":0,'
            '"processes":0},"most":null}},"compute_most":null},"used":{},'
            '"used_by_compute":{"cpu_millicores":0,"memory_mib":0,"tasks":0,'
            '"processes":0},"tenant_rule":{"weight":1,"jobs":null,"lanes":{},'
            '"cpu_millicores":null,"memory_mib":null},"memory":null,"kinds":[],'
            '"unknown_from_the_future":true}\''
        )
        await stored.commit()
    finally:
        await stored.close()
