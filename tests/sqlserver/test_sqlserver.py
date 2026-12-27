"""Behaviour that only the SQL Server backend has."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlsplit

import pytest
import pytest_asyncio

from fairlane import Client, JobContext, JobRegistry, JobState, Settings
from fairlane.domain.jobs.ports import Settlement
from fairlane.errors import JobRunningError, StoreError
from fairlane.infrastructure.persistence.sqlserver import SqlServerPool
from support.claims import claim_one
from support.jobs import Message, registry, reply
from support.sqlserver import SqlServerDatabase
from support.workers import eventually, finished, running

BLOCKED = 20


@pytest_asyncio.fixture
async def pool(database: SqlServerDatabase) -> AsyncIterator[SqlServerPool]:
    owned = SqlServerPool(database.url, size=2, wait_seconds=10)
    yield owned
    await owned.close()


@pytest.mark.parametrize("row_versions", [True, False])
async def test_open_submission_does_not_stop_the_workers(
    database: SqlServerDatabase, row_versions: bool
) -> None:
    """Other tenants and keys go on while an application keeps its transaction open."""
    await database.keep_row_versions(row_versions)
    settings = Settings(poll_seconds=0.1, database_wait_seconds=2)
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        transaction = await database.begin()
        uncommitted = await client.enqueue(
            reply,
            Message("a"),
            tenant="acme",
            idempotency_key="m",
            connection=transaction.connection,
        )
        async with running(client, registry):
            other = await client.enqueue(reply, Message("b"), tenant="globex")
            assert (
                await finished(client, other.job_id, tenant="globex")
            ).state is JobState.SUCCEEDED
            await transaction.commit()
            await transaction.close()
            assert (await finished(client, uncommitted.job_id)).state is JobState.SUCCEEDED


@pytest.mark.parametrize("row_versions", [True, False])
async def test_claims_pass_over_locked_jobs(
    database: SqlServerDatabase, row_versions: bool
) -> None:
    await database.keep_row_versions(row_versions)
    async with Client.connect(database.url) as client:
        await client.migrate()
        first = await client.enqueue(reply, Message("a"), tenant="acme")
        second = await client.enqueue(reply, Message("b"), tenant="globex")
        locker = await database.begin()
        with locker.connection.cursor() as cursor:
            cursor.execute(
                "SELECT id FROM fairlane_jobs WITH (UPDLOCK, ROWLOCK) WHERE id = ?", first.job_id
            )
        async with asyncio.timeout(5):
            assert await claim_one(client.store, first.job_id) is None
            assert await claim_one(client.store, second.job_id)
        await locker.rollback()
        await locker.close()


@pytest.mark.parametrize("refused", [0, 30, 99])
async def test_refused_row_undoes_its_whole_group(
    database: SqlServerDatabase, refused: int
) -> None:
    """The statements of a group travel together, and a failure in any of them has to be seen."""
    async with Client.connect(database.url) as client:
        await client.migrate()
        await database.rows(
            "ALTER TABLE fairlane_jobs ADD CONSTRAINT refuses CHECK (result <> 'refused')"
        )
        for number in range(100):
            await client.enqueue(reply, Message(str(number)), tenant="acme")
        ids = [job.id for job in await client.jobs(tenant="acme", limit=100)]
        claimed = list((await client.store.claim(ids, owner="worker", lease_seconds=60)).values())
        results = [str(number) for number in range(100)]

        with pytest.raises(StoreError):
            await client.store.settle(
                [
                    (
                        job,
                        Settlement(
                            state=JobState.SUCCEEDED,
                            result="refused" if number == refused else result,
                        ),
                    )
                    for number, (job, result) in enumerate(zip(claimed, results, strict=True))
                ]
            )
        running_jobs = await client.jobs(tenant="acme", states=[JobState.RUNNING], limit=100)
        assert len(running_jobs) == 100

        await client.store.settle(
            [
                (job, Settlement(state=JobState.SUCCEEDED, result=result))
                for job, result in zip(claimed, results, strict=True)
            ]
        )
        stored = await database.rows("SELECT id, result FROM fairlane_jobs")
        assert dict(stored) == dict(zip((job.id for job in claimed), results, strict=True))


async def test_client_that_shares_a_pool_works_until_the_pool_closes(
    database: SqlServerDatabase, pool: SqlServerPool
) -> None:
    client = Client.connect(database.url, pool=pool)
    async with client:
        await client.migrate()
        submitted = await client.enqueue(reply, Message("a"), tenant="acme")
    assert await client.get(submitted.job_id, tenant="acme") is not None
    async with client:
        assert await client.get(submitted.job_id, tenant="acme") is not None
    await pool.close()
    with pytest.raises(StoreError, match="client is closed"):
        await client.get(submitted.job_id, tenant="acme")
    assert pool.gate.in_use == 0


async def test_lost_connection_is_replaced_without_an_open_transaction(
    database: SqlServerDatabase, pool: SqlServerPool
) -> None:
    async with Client.connect(database.url, pool=pool) as client:
        await client.migrate()
        await database.end_connections()
        with pytest.raises(StoreError):
            await client.enqueue(reply, Message("a"), tenant="acme")
        submitted = await client.enqueue(reply, Message("b"), tenant="acme")
        assert await client.get(submitted.job_id, tenant="acme") is not None


async def test_server_gets_every_text_as_unicode(
    client: Client, database: SqlServerDatabase
) -> None:
    """The driver converts other texts itself, and on macOS two threads at once end the process."""
    await client.enqueue(reply, Message("a" * 5000), tenant="acme")
    texts = await database.rows(
        "SELECT sent.text FROM sys.dm_exec_cached_plans AS plans"
        " CROSS APPLY sys.dm_exec_sql_text(plans.plan_handle) AS sent"
        " CROSS APPLY sys.dm_exec_plan_attributes(plans.plan_handle) AS used"
        " WHERE used.attribute = 'dbid' AND used.value = DB_ID()"
        " AND sent.text LIKE '(%INSERT INTO fairlane_jobs%'"
    )
    declared = [text.partition("INSERT")[0] for (text,) in texts]
    assert any("nvarchar(max)" in types for types in declared)
    assert not [types for types in declared if " varchar" in types]


async def test_one_commit_ends_a_pooled_transaction(
    database: SqlServerDatabase, pool: SqlServerPool
) -> None:
    """Otherwise the next borrower would keep the locks and lose the work."""

    def order(connection: Any) -> None:
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO orders VALUES (1)")

    await database.rows("CREATE TABLE orders (number INT)")
    async with pool.transaction() as lent:
        await lent.call(order)
    assert await database.rows("SELECT number FROM orders WITH (READCOMMITTEDLOCK)") == [(1,)]


async def test_blocked_handlers_hold_no_connection(
    database: SqlServerDatabase, pool: SqlServerPool
) -> None:
    jobs = JobRegistry()
    arrived = 0
    release = asyncio.Event()

    @jobs.reads("answer")
    def answer(connection: Any) -> int:
        with connection.cursor() as cursor:
            return int(cursor.execute("SELECT 42").fetchval())

    @jobs.job("call-out", Message)
    async def call_out(context: JobContext, payload: Message) -> int:
        nonlocal arrived
        value = await context.read(answer)
        arrived += 1
        await release.wait()
        return value

    settings = Settings(poll_seconds=0.1)
    async with Client.connect(database.url, pool=pool, settings=settings) as client:
        await client.migrate()
        async with running(client, jobs, jobs_at_once=BLOCKED):
            submitted = [
                await client.enqueue(call_out, Message("a"), tenant="acme") for _ in range(BLOCKED)
            ]
            await eventually(lambda: arrived == BLOCKED)
            await eventually(lambda: pool.in_use == 0)
            release.set()
            for job in submitted:
                assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED


async def test_strict_isolation_of_a_caller_does_not_lock_a_running_job(
    database: SqlServerDatabase,
) -> None:
    await database.keep_row_versions(False)
    async with Client.connect(database.url) as client:
        await client.migrate()
        ids = [(await client.enqueue(reply, Message("a"), tenant="acme")).job_id for _ in range(3)]
        held = await client.store.claim(ids[:2], owner="w", lease_seconds=60)
        transaction = await database.begin()
        await transaction.run("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        connection = transaction.connection
        with pytest.raises(JobRunningError):
            await client.cancel(ids[0], tenant="acme", actor="orla", connection=connection)
        await client.cancel(ids[2], tenant="acme", actor="orla", connection=connection)
        assert set(await client.store.renew(list(held.values()), lease_seconds=60)) == set(held)
        await transaction.rollback()
        await transaction.close()


@pytest.mark.parametrize("row_versions", [True, False])
async def test_applications_that_store_their_schedules_at_once_do_not_lock_each_other(
    database: SqlServerDatabase, row_versions: bool
) -> None:
    await database.keep_row_versions(row_versions)
    # Shorter than the time after which the server itself ends a deadlock.
    settings = Settings(pool_size=6, database_wait_seconds=2)
    names = [f"report-{number}" for number in range(5)]
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        for hour in range(4):
            await asyncio.gather(
                *(
                    client.schedule(
                        reply,
                        Message("a"),
                        name=name,
                        tenant="acme",
                        rule=f"0 {hour} * * *",
                        zone="UTC",
                    )
                    for name in names
                )
            )
            await asyncio.gather(
                *(
                    client.change_schedule(name, tenant="acme", rule=f"30 {hour} * * *", zone="UTC")
                    for name in names
                )
            )
        assert [stored.schedule.name for stored in await client.schedules(tenant="acme")] == names


@pytest.mark.parametrize("wrong", ["password", "database"])
async def test_refused_connection_says_what_to_check_in_the_url(
    database: SqlServerDatabase, wrong: str
) -> None:
    parts = urlsplit(database.url)
    host = parts.netloc.rpartition("@")[2]
    changed = {
        "password": parts._replace(netloc=f"nobody:wrong@{host}"),
        "database": parts._replace(path="/fairlane_no_such_database"),
    }[wrong]
    async with Client.connect(changed.geturl()) as client:
        with pytest.raises(StoreError, match=f"Check the user.*{wrong}"):
            await client.jobs()
