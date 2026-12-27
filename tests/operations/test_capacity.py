"""Choosing the size of a worker from what the queue and the workers observed."""

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest

from fairlane import Client, JobContext, JobRegistry, Worker
from fairlane.cli.main import main
from fairlane.domain.scheduling.sizing import FEW_ATTEMPTS
from fairlane.errors import ConfigurationError
from fairlane.sdk.capacity import replay_capacity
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
    kind = next(item for item in report.kinds if item.kind == "quick")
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
    kind = next(item for item in report.kinds if item.kind == "quick")
    assert not kind.too_few
    assert kind.running.typical is not None
    assert kind.compute is False
    assert report.suggestion.jobs_at_once is not None
    assert report.suggestion.cpu_millicores is None
    assert report.window_starts_at < report.window_ends_at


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
    assert report.refused is None
    assert report.workers
    assert report.workers[0].left.cpu_millicores == 1000


async def test_full_workers_are_named_as_the_limit(client: Client, database: Database) -> None:
    hold = asyncio.Event()
    held_jobs = JobRegistry()

    @held_jobs.job("held-now", Order)
    async def held_now(context: JobContext, order: Order) -> int:
        await hold.wait()
        return order.number

    worker = Worker(client, held_jobs, settings=own(client, jobs_at_once=1), name="only")
    task = asyncio.create_task(worker.run())
    try:
        await until(lambda: _has_worker(client))
        first = await client.enqueue(held_now, Order(1))
        second = await client.enqueue(held_now, Order(2))
        third = await client.enqueue(held_now, Order(3))

        async def saturated() -> bool:
            seen = await client.capacity()
            workers = await client.workers()
            return seen.waiting >= 2 and any(item.report.running == 1 for item in workers)

        await until(saturated)
        report = await client.capacity()
        assert report.waiting >= 2
        assert "held-now" in report.bottleneck
        assert "full" in report.bottleneck
        room = await client.capacity(jobs_at_once=4)
        assert room.workers[0].left.tasks >= 1
        assert "full" not in room.bottleneck
        assert "held-now" in room.bottleneck
        assert await asyncio.to_thread(main, ["--database", database.url, "capacity"]) == 0
        hold.set()
        await finished(client, first.job_id, tenant=None)
        await finished(client, second.job_id, tenant=None)
        await finished(client, third.job_id, tenant=None)
    finally:
        hold.set()
        worker.stop()
        await task


async def test_record_and_replay_keep_kinds_and_leave_out_private_data(
    client: Client, tmp_path: Path
) -> None:
    async with running(client, jobs, jobs_at_once=2):
        submitted = await client.enqueue(quick, Order(7), tenant="acme")
        await finished(client, submitted.job_id, tenant="acme")
        path = tmp_path / "demand.json"
        live = await client.capacity(record=path)
    recorded = path.read_text()
    assert "acme" not in recorded
    assert submitted.job_id not in recorded
    replayed = replay_capacity(path)
    assert replayed.attempts == live.attempts
    assert replayed.kinds[0].kind == "quick"
    document = json.loads(recorded)
    assert "tenant" not in json.dumps(document["attempts"])
    assert "payload" not in recorded
    assert main(["capacity", "--replay", str(path)]) == 0


async def test_an_older_worker_report_is_still_read(client: Client, database: Database) -> None:
    async with running(client, jobs, jobs_at_once=1):
        await until(lambda: _has_worker(client))
        stored = (await client.workers())[0]
        assert stored.report.connections is not None
        rows = await database.rows("SELECT report FROM fairlane_workers")
        document = json.loads(rows[0][0])
        for key in (
            "connections",
            "process_cpu_seconds",
            "process_memory_mib",
            "peak_used",
            "compute",
        ):
            document.pop(key, None)
        document["unknown_from_the_future"] = True
        await _replace_worker_report(database, json.dumps(document))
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
        kind = next(item for item in report.kinds if item.kind == "inspect")
        assert kind.compute
        assert kind.child_cpu is not None
        assert kind.child_memory_mib is not None
        assert kind.child_memory_mib >= 1
        worker = report.workers[0]
        assert worker.process_cpu_seconds is not None
        assert stored.report.compute["inspect"].memory_peak_mib >= 1
        assert stored.report.compute["inspect"].attempts >= 1


async def _has_worker(client: Client) -> bool:
    return bool(await client.workers())


async def _compute_seen(client: Client) -> bool:
    workers = await client.workers()
    return bool(workers and workers[0].report.compute)


async def _replace_worker_report(database: Database, text: str) -> None:
    transaction = await database.begin()
    try:
        connection = transaction.connection
        module = type(connection).__module__
        if isinstance(connection, sqlite3.Connection):
            connection.execute("UPDATE fairlane_workers SET report = ?", (text,))
        elif "asyncpg" in module:
            await connection.execute("UPDATE fairlane_workers SET report = $1", text)
        elif "asyncmy" in module:
            async with connection.cursor() as cursor:
                await cursor.execute("UPDATE fairlane_workers SET report = %s", (text,))
        else:
            with connection.cursor() as cursor:
                cursor.execute("UPDATE fairlane_workers SET report = ?", (text,))
        await transaction.commit()
    finally:
        await transaction.close()
