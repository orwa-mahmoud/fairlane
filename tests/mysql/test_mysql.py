"""Behaviour that only the MySQL backend has."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncmy
import pytest
import pytest_asyncio
from asyncmy.cursors import DictCursor

from fairlane import Client, JobContext, JobRegistry, JobState, Settings
from fairlane.domain.jobs.entities import JobSubmission
from fairlane.domain.jobs.ports import JobStore
from fairlane.errors import ConfigurationError, StoreBusyError, StoreConflictError, StoreError
from fairlane.infrastructure.persistence.mysql import MysqlPool, connection_options
from fairlane.infrastructure.persistence.silent_server import SILENT_SECONDS
from support.claims import claim_one
from support.jobs import Message, reply
from support.mysql import MysqlDatabase
from support.sockets import longest_silence
from support.workers import eventually, finished, running

BLOCKED = 20


@pytest_asyncio.fixture
async def pool(database: MysqlDatabase) -> AsyncIterator[Any]:
    """A pool the application owns."""
    owned = await asyncmy.create_pool(minsize=0, maxsize=2, **connection_options(database.url))
    yield owned
    owned.close()
    await owned.wait_closed()


async def test_replay_is_found_from_an_older_snapshot(
    client: Client, database: MysqlDatabase
) -> None:
    """MySQL's default isolation hides rows that were committed after the first read."""
    transaction = await database.begin()
    await transaction.run("SELECT COUNT(*) FROM fairlane_jobs")
    first = await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="k")
    again = await client.enqueue(
        reply,
        Message("a"),
        tenant="acme",
        idempotency_key="k",
        connection=transaction.connection,
    )
    await transaction.commit()
    await transaction.close()
    assert (again.job_id, again.replayed) == (first.job_id, True)


async def test_open_submission_does_not_hold_up_the_tenants_claims(
    client: Client, store: JobStore, database: MysqlDatabase
) -> None:
    waiting = await client.enqueue(reply, Message("a"), tenant="acme")
    transaction = await database.begin()
    await client.enqueue(reply, Message("b"), tenant="acme", connection=transaction.connection)
    async with asyncio.timeout(2):
        claimed = await claim_one(store, waiting.job_id)
    await transaction.rollback()
    await transaction.close()
    assert claimed is not None


async def test_deadlock_undoes_a_callers_job_with_the_rest_of_its_work(
    client: Client, database: MysqlDatabase
) -> None:
    """MySQL undoes one of the two transactions whole, including its job."""
    # The first job of a new tenant would make the second caller wait for the first to commit.
    await client.enqueue(reply, Message("a"), tenant="acme")
    callers = [await database.begin() for _ in range(2)]
    both_hold_one = asyncio.Barrier(2)

    transaction = callers[0]
    await transaction.run("CREATE TABLE IF NOT EXISTS crossing (n INT PRIMARY KEY)")
    await transaction.run("INSERT INTO crossing VALUES (1), (2)")
    await transaction.commit()
    for caller in callers:
        await caller.connection.begin()

    async def cross(number: int) -> None:
        locks = (
            "SELECT n FROM crossing WHERE n = 1 FOR UPDATE",
            "SELECT n FROM crossing WHERE n = 2 FOR UPDATE",
        )
        caller = callers[number]
        await client.enqueue(reply, Message("a"), tenant="acme", connection=caller.connection)
        await caller.run(locks[number])
        await both_hold_one.wait()
        await caller.run(locks[1 - number])
        await caller.commit()

    async with asyncio.timeout(20):
        results = await asyncio.gather(cross(0), cross(1), return_exceptions=True)
    for caller in callers:
        await caller.close()
    assert sum(isinstance(result, Exception) for result in results) == 1
    assert await database.rows("SELECT COUNT(*) FROM fairlane_jobs") == [(2,)]


async def test_interrupted_migration_is_completed_by_the_next_one(
    database: MysqlDatabase,
) -> None:
    async with Client.connect(database.url) as client:
        await client.migrate()
        # The state an interruption leaves: some tables exist and no version is recorded.
        await database.rows("DROP TABLE fairlane_steps")
        await database.rows("DROP INDEX fairlane_jobs_due ON fairlane_jobs")
        await database.rows("DELETE FROM fairlane_schema")
        await client.migrate()
        await client.enqueue(reply, Message("a"), tenant="acme", ordering_key="chat")
    steps = await database.rows("SHOW TABLES LIKE 'fairlane_steps'")
    index = await database.rows(
        "SHOW INDEX FROM fairlane_jobs WHERE Key_name = 'fairlane_jobs_due'"
    )
    locks = await database.rows("SELECT COUNT(*) FROM fairlane_ordering_locks")
    assert (len(steps), len(index) > 0, locks) == (1, True, [(512,)])


async def test_connection_without_a_transaction_is_refused(
    client: Client, database: MysqlDatabase
) -> None:
    connection = await asyncmy.connect(autocommit=True, **connection_options(database.url))
    with pytest.raises(ConfigurationError, match="begin"):
        await client.enqueue(reply, Message("a"), tenant="acme", connection=connection)
    await connection.ensure_closed()


async def test_connections_that_return_dictionaries_are_shared(database: MysqlDatabase) -> None:
    """Applications often ask the driver for them, on a pool and on single connections."""
    options = connection_options(database.url) | {"cursor_cls": DictCursor}
    pool = await asyncmy.create_pool(minsize=0, maxsize=2, **options)
    async with Client.connect(database.url, pool=pool) as client:
        await client.migrate()
        async with pool.acquire() as connection:
            await connection.begin()
            first, again = [
                await client.enqueue(
                    reply,
                    Message("a"),
                    tenant="acme",
                    idempotency_key="k",
                    connection=connection,
                )
                for _ in range(2)
            ]
            await connection.commit()
        stored = await client.get(first.job_id, tenant="acme")
    pool.close()
    await pool.wait_closed()
    assert (again.job_id, again.replayed) == (first.job_id, True)
    assert stored is not None
    assert stored.submission.tenant == "acme"


async def test_server_that_takes_a_backslash_as_it_is_is_supported(
    database: MysqlDatabase,
) -> None:
    mode = "SET SESSION sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES')"
    options = connection_options(database.url) | {"init_command": mode}
    pool = await asyncmy.create_pool(minsize=0, maxsize=2, **options)
    async with Client.connect(database.url, pool=pool) as client:
        await client.migrate()
        await client.migrate()  # The second time it has to find the tables.
        submitted = await client.enqueue(reply, Message("it's a \\ here"), tenant="acme")
        stored = await client.get(submitted.job_id, tenant="acme")
    pool.close()
    await pool.wait_closed()
    assert stored is not None
    assert reply.payloads.decode(stored.submission.payload) == Message("it's a \\ here")


async def test_blocked_handlers_hold_no_connection(database: MysqlDatabase, pool: Any) -> None:
    jobs = JobRegistry()
    arrived = 0
    release = asyncio.Event()

    @jobs.job("call-out", Message)
    async def call_out(context: JobContext, payload: Message) -> None:
        nonlocal arrived
        arrived += 1
        await release.wait()

    settings = Settings(poll_seconds=0.1)
    async with Client.connect(database.url, pool=pool, settings=settings) as client:
        await client.migrate()
        async with running(client, jobs, jobs_at_once=BLOCKED):
            submitted = [
                await client.enqueue(call_out, Message("a"), tenant="acme") for _ in range(BLOCKED)
            ]
            await eventually(lambda: arrived == BLOCKED)
            await eventually(lambda: pool.freesize == pool.size)
            release.set()
            for job in submitted:
                assert (await finished(client, job.job_id)).state is JobState.SUCCEEDED


async def test_conflict_inside_a_callers_transaction_is_not_retried(
    store: JobStore, monkeypatch: pytest.MonkeyPatch, database: MysqlDatabase
) -> None:
    attempts = 0

    async def collide(*_: object) -> None:
        nonlocal attempts
        attempts += 1
        raise StoreConflictError("deadlock")

    monkeypatch.setattr(store, "_remember_tenant", collide)
    transaction = await database.begin()
    submission = JobSubmission(tenant="acme", kind="reply", payload="{}")
    with pytest.raises(StoreConflictError):
        await store.enqueue(submission, connection=transaction.connection)
    await transaction.rollback()
    await transaction.close()
    assert attempts == 1


async def test_connection_to_a_server_that_vanished_ends_soon(database: MysqlDatabase) -> None:
    """In a failover the former server closes nothing, and a worker would wait for it."""
    pool = MysqlPool(database.url, size=2, wait_seconds=5)
    async with pool.lend() as connection:
        assert longest_silence(connection) == SILENT_SECONDS
    await pool.close()


async def test_client_leaves_a_server_that_takes_no_writes(
    client: Client, database: MysqlDatabase
) -> None:
    """After a failover, connections to the former server stay open and refuse every write."""
    async with Client.connect(database.url, settings=Settings(pool_size=2)) as app:
        await app.enqueue(reply, Message("a"), tenant="acme")
        server = await database.begin()
        await server.run(
            "CREATE TABLE former SELECT id FROM information_schema.processlist"
            " WHERE db = DATABASE()"
        )
        await server.run(
            "CREATE TRIGGER refuse BEFORE INSERT ON fairlane_jobs FOR EACH ROW"
            " IF CONNECTION_ID() IN (SELECT id FROM former) THEN"
            " SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1290; END IF"
        )
        await server.close()
        with pytest.raises(StoreError, match="takes no writes"):
            await app.enqueue(reply, Message("b"), tenant="acme")
        await app.enqueue(reply, Message("c"), tenant="acme")


@pytest.mark.parametrize("wrong", ["password", "database"])
async def test_refused_connection_says_what_to_check_in_the_url(
    database: MysqlDatabase, wrong: str
) -> None:
    parts = urlsplit(database.url)
    host = parts.netloc.rpartition("@")[2]
    changed = {
        "password": parts._replace(netloc=f"nobody:wrong@{host}"),
        "database": parts._replace(path="/fairlane_no_such_database"),
    }
    async with Client.connect(urlunsplit(changed[wrong])) as client:
        with pytest.raises(StoreError, match=wrong):
            await client.check_schema()


@pytest.mark.parametrize("code", [1040, 1203, 1226])
async def test_server_without_a_free_connection_is_busy(
    client: Client, database: MysqlDatabase, code: int
) -> None:
    """An application that tries again when the database is busy does so here too."""
    await _refuse_jobs(database, code)
    with pytest.raises(StoreBusyError):
        await client.enqueue(reply, Message("a"), tenant="acme")


async def test_user_without_a_right_is_told_so(client: Client, database: MysqlDatabase) -> None:
    await _refuse_jobs(database, 1142)
    with pytest.raises(StoreError, match="lacks a right"):
        await client.enqueue(reply, Message("a"), tenant="acme")


async def _refuse_jobs(database: MysqlDatabase, code: int) -> None:
    """Let the server answer a new job with an error of its own."""
    server = await database.begin()
    await server.run(
        "CREATE TRIGGER refuse BEFORE INSERT ON fairlane_jobs FOR EACH ROW"
        f" SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = {code}"
    )
    await server.close()
