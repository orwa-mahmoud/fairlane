"""Creating and upgrading the tables, on every database."""

import asyncio

import pytest

from fairlane import Client, JobState, Worker
from fairlane.errors import SchemaError, StoreError
from fairlane.infrastructure.persistence import schema, sql_store
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import STANDARD_ROLE, finished, running

ADD_COLUMN = "ALTER TABLE fairlane_history ADD extra {number} DEFAULT 5 NOT NULL"


def add_version(monkeypatch: pytest.MonkeyPatch, *statements: str) -> None:
    """Pretend that this release knows one schema version more."""
    newer = schema.SCHEMA_VERSION + 1
    monkeypatch.setitem(schema.MIGRATIONS, newer, statements)
    monkeypatch.setattr(sql_store, "SCHEMA_VERSION", newer)


async def test_upgrade_keeps_jobs_and_happens_once_under_contention(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    submitted = await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="k")
    await client.cancel(submitted.job_id, tenant="acme", actor="orla")
    add_version(monkeypatch, ADD_COLUMN)
    async with Client.connect(database.url) as other:
        await asyncio.gather(client.migrate(), other.migrate(), client.migrate())
    assert await database.rows("SELECT extra FROM fairlane_history") == [(5,)]
    versions = await database.rows("SELECT version FROM fairlane_schema ORDER BY version")
    assert versions == [(version,) for version in range(1, schema.SCHEMA_VERSION + 2)]
    replay = await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="k")
    assert replay.job_id == submitted.job_id


async def test_jobs_stored_before_owners_existed_still_run_and_replay(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Client.connect(database.url) as client:
        with monkeypatch.context() as earlier:
            earlier.setattr(sql_store, "SCHEMA_VERSION", 1)
            await client.migrate()
        stored = await database.begin()
        for statement in (
            "INSERT INTO fairlane_tenants (tenant, lane) VALUES ('acme', 'standard')",
            "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane, priority,"
            " cpu_millicores, memory_mib, processes, max_attempts, idempotency_key, state, due_at,"
            " created_at, attempt_limit) VALUES ('old', 'acme', 'reply', 1, '{\"text\":\"a\"}',"
            " 'standard', 0, 50, 32, 0, 3, 'k', 'waiting', 1, 1, 3)",
            "INSERT INTO fairlane_idempotency_keys (tenant, kind, idempotency_key, fingerprint,"
            " job_id, created_at) VALUES ('acme', 'reply', 'k',"
            " '5d5e755e990ae5719b7fdbb505a386028fd1a70f95f16be1b1e09b867b2a8016', 'old', 1)",
        ):
            await stored.run(statement)
        await stored.commit()
        await stored.close()
        await client.migrate()
        replay = await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="k")
        assert (replay.replayed, replay.job_id) == (True, "old")
        async with running(client, registry):
            job = await finished(client, "old")
    assert (job.state, job.submission.owner) == (JobState.SUCCEEDED, None)


async def test_failed_upgrade_can_be_repeated(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    create = "CREATE TABLE fairlane_extra (n {number} NOT NULL)"
    with monkeypatch.context() as broken:
        add_version(broken, create, "CREATE TABLE fairlane_extra_two (broken")
        with pytest.raises(StoreError):
            await client.migrate()
    await client.store.check_schema()
    add_version(monkeypatch, create, "CREATE TABLE fairlane_extra_two (n {number} NOT NULL)")
    await client.migrate()
    await client.store.check_schema()
    assert await database.rows("SELECT COUNT(*) FROM fairlane_extra_two") == [(0,)]


@pytest.mark.parametrize("newer", [False, True])
async def test_worker_with_another_schema_touches_nothing(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch, newer: bool
) -> None:
    submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    add_version(monkeypatch, ADD_COLUMN)
    if newer:
        await client.migrate()
        monkeypatch.undo()
    with pytest.raises(SchemaError, match="Upgrade Fairlane" if newer else "fairlane migrate"):
        await Worker(client, registry, role=STANDARD_ROLE).run()
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.attempts) == (JobState.WAITING, 0)


async def test_empty_database_is_reported_before_work_starts(database: Database) -> None:
    async with Client.connect(database.url) as client:
        with pytest.raises(SchemaError, match="fairlane migrate"):
            await Worker(client, registry, role=STANDARD_ROLE).run()
