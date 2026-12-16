"""The database goes away for longer than a lease and comes back."""

import asyncio
from pathlib import Path

import pytest

from fairlane import Client, JobState, Settings, Worker
from support.databases import Database
from support.fault_jobs import Work, jobs, read_trace, repeatable
from support.outage import breakable
from support.workers import STANDARD_ROLE, eventually, finished

pytestmark = pytest.mark.faults

LEASE_SECONDS = 0.6
OUTAGES = 2


async def test_worker_recovers_by_itself_after_an_outage(
    client: Client, database: Database, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    trace = tmp_path / "trace"
    trace.touch()
    settings = Settings(
        lease_seconds=LEASE_SECONDS, poll_seconds=0.05, pool_size=3, database_wait_seconds=0.1
    )
    async with (
        breakable(database) as link,
        Client.connect(link.url, settings=settings) as worker_client,
    ):
        submitted = [
            await client.enqueue(repeatable, Work(str(trace), 0.2), tenant="acme", ordering_key=key)
            for key in ("a", "a", "b", "b", None, None)
        ]
        worker = Worker(worker_client, jobs, role=STANDARD_ROLE)
        running = asyncio.create_task(worker.run())
        await eventually(lambda: len(read_trace(trace)) >= 3)
        for _ in range(OUTAGES):
            await link.cut()
            await asyncio.sleep(2 * LEASE_SECONDS)
            await link.restore()
            await asyncio.sleep(0.2)
        for job in submitted:
            ended = await finished(client, job.job_id)
            assert ended.state is JobState.SUCCEEDED
            assert ended.lease is None
        worker.stop()
        async with asyncio.timeout(10):
            await running
        usage = worker_client.store.pool_usage()
        assert (usage.in_use, usage.waiting) == (0, 0)
        # The connection that comes back first can write at once: nothing was left open on it.
        again = await worker_client.enqueue(repeatable, Work(str(trace), 0), tenant="acme")
        assert await client.get(again.job_id, tenant="acme") is not None
    announced = [record for record in caplog.records if "cannot read the queue" in record.message]
    assert len(announced) <= OUTAGES, "An outage is logged once, not at every attempt."
