"""Creating and upgrading the tables, on every database."""

import asyncio

import pytest

from fairlane import ALL, Client, JobState, TenantGuard, Worker
from fairlane.errors import ConfigurationError, SchemaError, StoreError
from fairlane.infrastructure.persistence import schema, schema_queries
from support.databases import Database
from support.jobs import Message, registry, reply
from support.workers import finished, own, running

ADD_COLUMN = "ALTER TABLE fairlane_history ADD extra {number} DEFAULT 5 NOT NULL"

TABLES = (
    "fairlane_jobs",
    "fairlane_history",
    "fairlane_steps",
    "fairlane_schedules",
    "fairlane_tenants",
    "fairlane_workers",
    "fairlane_worker_tenants",
    "fairlane_idempotency_keys",
    "fairlane_events",
    "fairlane_refused_messages",
)


def add_version(
    monkeypatch: pytest.MonkeyPatch, *statements: str, works_with: int | None = None
) -> None:
    """Pretend that this release knows one schema version more, which no earlier one can use."""
    newer = max(schema.MIGRATIONS) + 1
    monkeypatch.setitem(schema.MIGRATIONS, newer, statements)
    monkeypatch.setitem(schema.WORKS_WITH, newer, works_with or newer)
    monkeypatch.setattr(schema_queries, "SCHEMA_VERSION", newer)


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
            earlier.setattr(schema_queries, "SCHEMA_VERSION", 1)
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


async def test_job_that_failed_before_errors_had_codes_is_still_shown(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Client.connect(database.url) as client:
        with monkeypatch.context() as earlier:
            earlier.setattr(schema_queries, "SCHEMA_VERSION", 2)
            await client.migrate()
        stored = await database.begin()
        await stored.run(
            "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane, priority,"
            " cpu_millicores, memory_mib, processes, max_attempts, state, due_at, created_at,"
            " attempts, attempt_limit, finished_at, error) VALUES ('old', 'acme', 'reply', 1,"
            " '{\"text\":\"a\"}', 'standard', 0, 50, 32, 0, 1, 'failed', 1, 1, 1, 1, 2,"
            " 'ValueError')"
        )
        await stored.commit()
        await stored.close()
        await client.migrate()
        (job,) = await client.jobs(tenant="acme", states=[JobState.FAILED])
    assert (job.id, job.outcome.error, job.outcome.error_code) == ("old", "ValueError", None)


async def test_worker_of_the_release_before_brokers_goes_on_beside_a_newer_one(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with Client.connect(database.url) as client:
        with monkeypatch.context() as released:
            released.setattr(schema_queries, "SCHEMA_VERSION", 3)
            await client.migrate()
        stored = await database.begin()
        # As the released version stores a job: it names no column that came later.
        old_job = (
            "INSERT INTO fairlane_jobs (id, tenant, kind, payload_version, payload, lane, priority,"
            " cpu_millicores, memory_mib, processes, max_attempts, state, due_at, created_at,"
            " attempt_limit) VALUES ('{id}', 'acme', 'reply', 1, '{{\"text\":\"a\"}}',"
            " 'standard', 0, 50, 32, 0, 3, 'waiting', 1, 1, 3)"
        )
        await stored.run("INSERT INTO fairlane_tenants (tenant, lane) VALUES ('acme', 'standard')")
        await stored.run(old_job.format(id="before"))
        await stored.commit()
        await stored.close()
        await client.migrate()
        stored = await database.begin()
        await stored.run(old_job.format(id="after"))
        await stored.commit()
        await stored.close()
        with monkeypatch.context() as released:
            released.setattr(schema_queries, "SCHEMA_VERSION", 3)
            await client.check_schema()
        async with running(client, registry):
            for job_id in ("before", "after"):
                assert (await finished(client, job_id)).state is JobState.SUCCEEDED
        assert not await client.events(tenant=ALL)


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
        await Worker(client, registry, settings=own(client)).run()
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.attempts) == (JobState.WAITING, 0)


async def test_worker_keeps_running_while_a_newer_release_adds_columns(
    database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The columns arrive under open connections that have already read and written these tables."""
    async with Client.connect(database.url) as older, Client.connect(database.url) as newer:
        await older.migrate()

        async def run_some(client: Client, key: str) -> None:
            for number in range(5):
                job = await client.enqueue(
                    reply,
                    Message("a"),
                    tenant="acme",
                    ordering_key="chat",
                    idempotency_key=f"{key}-{number}",
                )
                assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED

        async with running(older, registry):
            await run_some(older, "before")
            with monkeypatch.context() as release:
                add_version(
                    release,
                    *(
                        f"ALTER TABLE {table} ADD extra {{number}} DEFAULT 5 NOT NULL"
                        for table in TABLES
                    ),
                    works_with=schema.SCHEMA_VERSION,
                )
                await newer.migrate()
                await newer.store.check_schema()
            await run_some(older, "after")
            async with running(newer, registry):
                await run_some(older, "beside")
                await run_some(newer, "newer")
        # A worker of the older release also starts on these tables, and its migrate leaves them.
        await older.migrate()
        async with running(older, registry):
            await run_some(older, "restarted")


async def test_first_change_to_a_job_after_columns_arrive_succeeds(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A database may undo a transaction that prepared its statements before the tables changed."""
    jobs = [await client.enqueue(reply, Message("a"), tenant="acme") for _ in range(2)]
    await client.cancel(jobs[0].job_id, tenant="acme", actor="orla")
    with monkeypatch.context() as release:
        add_version(
            release,
            "ALTER TABLE fairlane_jobs ADD extra {number} NULL",
            works_with=schema.SCHEMA_VERSION,
        )
        async with Client.connect(database.url) as newer:
            await newer.migrate()
    await client.cancel(jobs[1].job_id, tenant="acme", actor="orla")
    job = await client.get(jobs[1].job_id, tenant="acme")
    assert job is not None
    assert job.state is JobState.CANCELLED


async def test_one_change_that_needs_a_newer_release_is_enough_to_refuse(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later change that is harmless by itself does not hide an earlier one that is not."""
    known = schema.SCHEMA_VERSION
    with monkeypatch.context() as release:
        add_version(release, "CREATE TABLE fairlane_extra (n {number} NOT NULL)")
        add_version(release, ADD_COLUMN, works_with=known)
        await client.migrate()
    for attempt in (client.migrate, client.check_schema):
        with pytest.raises(SchemaError, match=f"knows version {known + 1} or later. Upgrade"):
            await attempt()


async def test_empty_database_is_reported_before_work_starts(database: Database) -> None:
    async with Client.connect(database.url) as client:
        with pytest.raises(SchemaError, match="fairlane migrate"):
            await Worker(client, registry, settings=own(client)).run()


@pytest.mark.engine("sqlite", "mysql", "sqlserver")
async def test_database_that_cannot_guard_rows_refuses_before_it_changes_anything(
    database: Database,
) -> None:
    async with Client.connect(database.url) as client:
        with pytest.raises(ConfigurationError, match="Only PostgreSQL"):
            await client.migrate(guard=TenantGuard(user="app", setting="app.tenant"))
        with pytest.raises(SchemaError, match="schema version 0"):
            await client.check_schema()


async def test_work_on_missing_or_old_tables_names_the_command(database: Database) -> None:
    async with Client.connect(database.url) as client:
        with pytest.raises(SchemaError, match="fairlane migrate"):
            await client.enqueue(reply, Message("first"))
        await client.migrate()
        await client.enqueue(reply, Message("second"))
        await database.rows("ALTER TABLE fairlane_jobs DROP COLUMN error_code")
        with pytest.raises(SchemaError, match="fairlane migrate"):
            await client.jobs()
