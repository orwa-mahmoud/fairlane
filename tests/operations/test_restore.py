"""Backup and restore, following the steps in the operations guide."""

from pathlib import Path

import pytest

from fairlane import (
    ALL,
    Client,
    EventState,
    JobContext,
    JobRegistry,
    JobState,
    Publish,
    Resolution,
    Settings,
)
from fairlane.brokers import MemoryBroker, MemoryTopic
from fairlane.infrastructure.persistence import schema
from migrations.test_migrations import add_version
from operations.backups import backup, restore
from operations.jobs import Letter, jobs, send_once, sent_ids
from support.bridges import carrying, publishing
from support.databases import Database
from support.jobs import Message
from support.processes import worker_process
from support.workers import eventually, finished, running, until

SETTINGS = Settings(lease_seconds=1.0, poll_seconds=0.05)
announced = JobRegistry()
UNFINISHED = (
    JobState.WAITING,
    JobState.RUNNING,
    JobState.RETRYING,
    JobState.SCHEDULED,
    JobState.UNCERTAIN,
)


@announced.job("announce", Message, publish=Publish.OUTCOME)
async def announce(context: JobContext, message: Message) -> str:
    return message.text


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


async def test_restored_event_is_sent_again_as_the_one_a_receiver_knows(
    database: Database, tmp_path: Path
) -> None:
    copy = tmp_path / "queue.backup"
    broker = MemoryBroker()
    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.migrate()
        async with running(client, announced):
            posted = await client.enqueue(announce, Message("a"), tenant="acme")
            await finished(client, posted.job_id)
        backup(database, copy)
        async with carrying(client, publishing(MemoryTopic(broker=broker))):
            await eventually(lambda: len(broker.events) == 1)

    restore(database, copy)

    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.check_schema()
        (waiting,) = await client.events(tenant="acme", state=EventState.WAITING)
        assert waiting.job_id == posted.job_id
        async with carrying(client, publishing(MemoryTopic(broker=broker))):
            await eventually(lambda: len(broker.events) == 2)
    first, again = broker.events
    assert (first.id, first.body) == (again.id, again.body)


async def test_restore_lets_migrate_run_after_a_later_release_added_a_table(
    database: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A restore into an empty database removes a table that a later release added."""
    copy = tmp_path / "queue.backup"
    known = schema.SCHEMA_VERSION
    extra = "CREATE TABLE fairlane_extra (n {number} NOT NULL)"
    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.migrate()
        backup(database, copy)
        add_version(monkeypatch, extra)
        await client.migrate()
        assert await database.rows("SELECT COUNT(*) FROM fairlane_extra") == [(0,)]

    restore(database, copy)

    assert await database.rows("SELECT MAX(version) FROM fairlane_schema") == [(known,)]
    assert await database.rows(_later_table(database.url)) == []
    async with Client.connect(database.url, settings=SETTINGS) as client:
        await client.migrate()
        await client.check_schema()
    assert await database.rows("SELECT COUNT(*) FROM fairlane_extra") == [(0,)]


def _ready(path: str) -> None:
    Path(path).touch()


def _later_table(url: str) -> str:
    match url.partition(":")[0]:
        case "sqlite":
            return "SELECT name FROM sqlite_master WHERE name = 'fairlane_extra'"
        case "postgres":
            return (
                "SELECT tablename FROM pg_tables"
                " WHERE schemaname = current_schema() AND tablename = 'fairlane_extra'"
            )
        case "mysql":
            return "SHOW TABLES LIKE 'fairlane_extra'"
        case "sqlserver":
            return "SELECT name FROM sys.tables WHERE name = 'fairlane_extra'"
        case other:
            raise AssertionError(f"No table list is named for {other}.")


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
