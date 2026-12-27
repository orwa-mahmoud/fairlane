"""Upgrade, backup and restore, following the steps in the operations guide."""

from pathlib import Path

from fairlane import ALL, Client, JobState, Resolution, Settings
from operations.backups import backup, restore
from operations.jobs import Letter, jobs, send_once, sent_ids
from support.databases import Database
from support.processes import worker_process
from support.workers import eventually, finished, running, until

SETTINGS = Settings(lease_seconds=1.0, poll_seconds=0.05)
UNFINISHED = (
    JobState.WAITING,
    JobState.RUNNING,
    JobState.RETRYING,
    JobState.SCHEDULED,
    JobState.UNCERTAIN,
)


async def test_restore_does_not_repeat_a_send_that_ran_after_the_backup(
    database: Database, tmp_path: Path
) -> None:
    sent = str(tmp_path / "sent")
    _ready(sent)
    copy = tmp_path / "queue.backup"
    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.migrate()
        posted = await client.enqueue(send_once, Letter(sent), tenant="acme")
        backup(database, copy)
        async with running(client, jobs):
            done = await finished(client, posted.job_id)
        assert done.state is JobState.SUCCEEDED
        assert sent_ids(sent) == [posted.job_id]

    restore(database, copy)

    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.check_schema()
        restored = await client.get(posted.job_id, tenant="acme")
        assert restored is not None
        assert restored.state is JobState.WAITING
        await _settle_after_restore(client, sent)
        async with running(client, jobs):
            await _resolve_uncertain(client, sent)
            job = await client.get(posted.job_id, tenant="acme")
        assert job is not None
        assert job.state is JobState.CANCELLED
        assert sent_ids(sent) == [posted.job_id]


async def test_restore_holds_a_send_that_was_running_at_the_backup(
    database: Database, tmp_path: Path
) -> None:
    sent = str(tmp_path / "sent")
    _ready(sent)
    copy = tmp_path / "queue.backup"
    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.migrate()
        posted = await client.enqueue(send_once, Letter(sent, hold="1"), tenant="acme")
        async with worker_process(database.url, registry="operations.jobs"):
            await eventually(lambda: sent_ids(sent) == [posted.job_id])
            backup(database, copy)
        job = await client.get(posted.job_id, tenant="acme")
        assert job is not None
        assert job.state is JobState.RUNNING

    restore(database, copy)

    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.check_schema()
        restored = await client.get(posted.job_id, tenant="acme")
        assert restored is not None
        assert restored.state is JobState.RUNNING
        await until(lambda: _worker_lost(client, posted.job_id))
        await _settle_after_restore(client, sent)
        async with running(client, jobs):
            await _resolve_uncertain(client, sent)
            job = await client.get(posted.job_id, tenant="acme")
        assert job is not None
        assert job.state in {JobState.SUCCEEDED, JobState.CANCELLED}
        assert sent_ids(sent) == [posted.job_id]


async def test_upgrade_runs_while_workers_keep_working(database: Database, tmp_path: Path) -> None:
    sent = str(tmp_path / "sent")
    _ready(sent)
    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.migrate()
        async with running(client, jobs):
            await client.migrate()
            await client.check_schema()
            posted = await client.enqueue(send_once, Letter(sent), tenant="acme")
            done = await finished(client, posted.job_id)
        assert done.state is JobState.SUCCEEDED
        await client.check_schema()


def _ready(path: str) -> None:
    Path(path).touch()


async def _worker_lost(client: Client, job_id: str) -> bool:
    job = await client.get(job_id, tenant="acme")
    return job is not None and job.worker_lost_at is not None


async def _settle_after_restore(client: Client, sent: str) -> None:
    """Cancel unfinished jobs whose send is already in the record outside the queue."""
    already = set(sent_ids(sent))
    before: int | None = None
    while True:
        page = await client.jobs(tenant=ALL, states=list(UNFINISHED), limit=500, before=before)
        for job in page:
            if job.id not in already:
                continue
            ended = await client.cancel(
                job.id,
                tenant=job.submission.tenant,
                actor="orla",
                reason="already done after the backup",
            )
            if ended.state is JobState.UNCERTAIN:
                await client.resolve(
                    ended,
                    Resolution.SUCCEEDED,
                    actor="orla",
                    reason="the letter is in the sent record",
                )
        if len(page) < 500:
            return
        before = page[-1].sequence


async def _resolve_uncertain(client: Client, sent: str) -> None:
    already = set(sent_ids(sent))
    for job in await client.jobs(tenant=ALL, states=[JobState.UNCERTAIN], limit=500):
        if job.id not in already:
            continue
        await client.resolve(
            job,
            Resolution.SUCCEEDED,
            actor="orla",
            reason="the letter is in the sent record",
        )
