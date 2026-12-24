"""Submitting jobs, on every database."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fairlane import ALL, Client, JobState
from fairlane.domain.jobs.ports import Submitted
from fairlane.errors import (
    IdempotencyConflictError,
    IdempotencyKeyBusyError,
    InvalidJobError,
    JobNotFoundError,
)
from support.databases import Database
from support.jobs import Message, export, reply

AWKWARD_TEXT = "مرحبا 👋 'quoted' \"double\" \\ back\nline"


async def test_stored_job_reads_back_exactly(client: Client) -> None:
    due = datetime.now(UTC) + timedelta(days=1, microseconds=1)
    submitted = await client.enqueue(
        reply,
        Message(AWKWARD_TEXT),
        tenant="acme",
        due_at=due,
        priority=7,
        ordering_key="chat-é",
        idempotency_key="request-1",
    )
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert reply.payloads.decode(job.submission.payload) == Message(AWKWARD_TEXT)
    assert (job.state, job.due_at, job.submission.due_at) == (JobState.SCHEDULED, due, due)
    assert job.submission.demand == reply.options.demand
    assert (job.submission.priority, job.submission.ordering_key) == (7, "chat-é")


async def test_job_is_invisible_to_other_tenants(client: Client) -> None:
    submitted = await client.enqueue(reply, Message("hi"), tenant="acme")
    assert await client.get(submitted.job_id, tenant="globex") is None


async def test_forgotten_tenant_never_reaches_the_job_of_a_tenant(client: Client) -> None:
    theirs = await client.enqueue(reply, Message("hi"), tenant="acme")
    system = await client.enqueue(reply, Message("hi"))
    assert await client.get(theirs.job_id) is None
    assert [job.id for job in await client.jobs()] == [system.job_id]
    assert [job.id for job in await client.jobs(tenant="acme")] == [theirs.job_id]
    with pytest.raises(JobNotFoundError, match="give the tenant"):
        await client.cancel(theirs.job_id, actor="orla")
    with pytest.raises(InvalidJobError):
        await client.get(system.job_id, tenant="")
    cancelled = await client.cancel(system.job_id, actor="orla")
    assert (cancelled.state, cancelled.submission.tenant) == (JobState.CANCELLED, None)
    assert len(await client.history(system.job_id)) == 1


async def test_owner_finds_the_jobs_of_one_user_inside_one_tenant(client: Client) -> None:
    mine = await client.enqueue(reply, Message("a"), tenant="acme", owner="user-7")
    await client.enqueue(reply, Message("a"), tenant="acme", owner="user-8")
    nobody = await client.enqueue(reply, Message("a"), tenant="acme")
    same_id_elsewhere = await client.enqueue(reply, Message("a"), tenant="globex", owner="user-7")
    without_tenant = await client.enqueue(reply, Message("a"), owner="user-7")

    async def listed(**query: Any) -> list[str]:
        return [job.id for job in await client.jobs(**query)]

    assert await listed(tenant="acme", owner="user-7") == [mine.job_id]
    assert await listed(tenant="acme", owner="user-7", kind="export") == []
    assert await listed(tenant="globex", owner="user-7") == [same_id_elsewhere.job_id]
    assert await listed(owner="user-7") == [without_tenant.job_id]
    everyone = await listed(tenant="acme")
    assert (len(everyone), nobody.job_id in everyone) == (3, True)
    with pytest.raises(InvalidJobError):
        await listed(tenant="acme", owner="")


async def test_all_tenants_are_listed_and_counted_together_only_when_asked(
    client: Client,
) -> None:
    acme = await client.enqueue(reply, Message("a"), tenant="acme", owner="user-7")
    globex = await client.enqueue(reply, Message("a"), tenant="globex", owner="user-7")
    nobody = await client.enqueue(reply, Message("a"))
    await client.cancel(globex.job_id, tenant="globex", actor="admin")

    async def listed(**query: Any) -> list[str]:
        return [job.id for job in await client.jobs(**query)]

    async def counted(**query: Any) -> dict[str, int]:
        return {state: jobs for state, jobs in (await client.counts(**query)).items() if jobs}

    assert await listed(tenant=ALL) == [nobody.job_id, globex.job_id, acme.job_id]
    assert await listed(tenant=ALL, job_id=acme.job_id) == [acme.job_id]
    assert await listed(tenant="globex", job_id=acme.job_id) == []
    first = await client.jobs(tenant=ALL, limit=1)
    assert await listed(tenant=ALL, before=first[-1].sequence) == [globex.job_id, acme.job_id]
    assert await listed(tenant=ALL, states=[JobState.CANCELLED]) == [globex.job_id]
    assert await listed(tenant=ALL, owner="user-7") == [globex.job_id, acme.job_id]
    assert await listed(tenant="acme") == [acme.job_id]
    assert await listed() == [nobody.job_id]

    assert await counted(tenant=ALL) == {"waiting": 2, "cancelled": 1}
    assert await counted(tenant=ALL, stop_at=1) == {"waiting": 1, "cancelled": 1}
    assert await counted(tenant=ALL, owner="user-7") == {"waiting": 1, "cancelled": 1}
    assert await counted(tenant="acme") == {"waiting": 1}
    assert await counted() == {"waiting": 1}
    assert len(await client.counts()) == len(JobState)


async def test_repeated_request_for_another_owner_is_refused(client: Client) -> None:
    first = await client.enqueue(reply, Message("a"), owner="user-7", idempotency_key="k")
    again = await client.enqueue(reply, Message("a"), owner="user-7", idempotency_key="k")
    assert (again.replayed, again.job_id) == (True, first.job_id)
    for owner in ("user-8", None):
        with pytest.raises(IdempotencyConflictError):
            await client.enqueue(reply, Message("a"), owner=owner, idempotency_key="k")


@pytest.mark.parametrize("commit", [True, False])
async def test_job_shares_the_fate_of_the_business_row(
    client: Client, database: Database, commit: bool
) -> None:
    setup = await database.begin()
    await setup.run("CREATE TABLE orders (number INTEGER)")
    await setup.commit()
    await setup.close()

    transaction = await database.begin()
    await transaction.run("INSERT INTO orders (number) VALUES (1)")
    submitted = await client.enqueue(
        reply,
        Message("order 1"),
        tenant="acme",
        idempotency_key="order-1",
        connection=transaction.connection,
    )
    assert await client.get(submitted.job_id, tenant="acme") is None
    await (transaction.commit() if commit else transaction.rollback())
    await transaction.close()

    stored = await client.get(submitted.job_id, tenant="acme")
    orders = await database.rows("SELECT number FROM orders")
    assert (stored is not None, len(orders)) == (commit, int(commit))
    repeated = await client.enqueue(
        reply, Message("order 1"), tenant="acme", idempotency_key="order-1"
    )
    assert repeated.replayed is commit
    assert (repeated.job_id == submitted.job_id) is commit


async def test_racing_duplicates_create_one_job(client: Client, database: Database) -> None:
    async with Client.connect(database.url) as other:
        results = await asyncio.gather(
            *(
                producer.enqueue(reply, Message("hi"), tenant="acme", idempotency_key="k")
                for producer in (client, other) * 10
            )
        )
    assert len({result.job_id for result in results}) == 1
    assert sum(not result.replayed for result in results) == 1
    assert await database.rows("SELECT COUNT(*) FROM fairlane_jobs") == [(1,)]


@pytest.mark.parametrize("commit", [True, False])
@pytest.mark.parametrize("joined", [True, False])
async def test_key_that_is_being_saved_is_refused_without_waiting(
    client: Client, database: Database, joined: bool, commit: bool
) -> None:
    setup = await database.begin()
    await setup.run("CREATE TABLE orders (number INTEGER)")
    await setup.commit()
    await setup.close()

    async def submit(connection: object | None) -> Submitted:
        return await client.enqueue(
            reply,
            Message("order 1"),
            tenant="acme",
            idempotency_key="order-1",
            connection=connection,
            wait_for_key=False,
        )

    holder = await database.begin()
    first = await submit(holder.connection)
    assert (await submit(holder.connection)).job_id == first.job_id

    mine = await database.begin()
    connection = mine.connection if joined else None
    with pytest.raises(IdempotencyKeyBusyError, match="saved nothing"):
        await submit(connection)
    await (holder.commit() if commit else holder.rollback())
    await holder.close()

    again = await submit(connection)
    await mine.run("INSERT INTO orders (number) VALUES (1)")
    await mine.commit()
    await mine.close()
    assert (again.replayed, again.job_id == first.job_id) == (commit, commit)
    assert [job.id for job in await client.jobs(tenant="acme")] == [again.job_id]
    assert len(await database.rows("SELECT number FROM orders")) == 1


@pytest.mark.engine("postgres", "mysql", "sqlserver")
async def test_submission_that_does_not_wait_leaves_other_keys_free(
    client: Client, database: Database
) -> None:
    await client.enqueue(reply, Message("a"), tenant="acme")
    transactions = [await database.begin() for _ in range(3)]
    for number, transaction in enumerate(transactions):
        submitted = await client.enqueue(
            reply,
            Message("a"),
            tenant="acme",
            idempotency_key=f"key-{number}",
            connection=transaction.connection,
            wait_for_key=False,
        )
        assert not submitted.replayed
    for transaction in transactions:
        await transaction.commit()
        await transaction.close()
    assert len(await client.jobs(tenant="acme")) == 4


async def test_submission_that_waits_lets_the_one_before_it_commit(
    client: Client, database: Database
) -> None:
    """Both belong to one process, so the wait must leave its event loop free."""
    first, second = await database.begin(), await database.begin()

    async def submit(connection: object) -> Submitted:
        return await client.enqueue(
            reply, Message("a"), tenant="acme", ordering_key="chat", connection=connection
        )

    before = await submit(first.connection)
    waiting = asyncio.create_task(submit(second.connection))
    done, _ = await asyncio.wait([waiting], timeout=0.1)
    assert not done
    await first.commit()
    await first.close()
    after = await waiting
    await second.commit()
    await second.close()
    jobs = [job.id for job in await client.jobs(tenant="acme")]
    assert sorted(jobs) == sorted([before.job_id, after.job_id])


async def test_not_waiting_for_a_key_needs_a_key(client: Client) -> None:
    with pytest.raises(InvalidJobError, match="idempotency_key"):
        await client.enqueue(reply, Message("a"), ordering_key="chat", wait_for_key=False)


async def test_reused_key_with_new_payload_is_refused(client: Client) -> None:
    first = await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="k")
    with pytest.raises(IdempotencyConflictError) as caught:
        await client.enqueue(reply, Message("b"), tenant="acme", idempotency_key="k")
    assert caught.value.job_id == first.job_id


async def test_keys_are_scoped_exactly(client: Client) -> None:
    """Tenant, kind, letter case and accents all separate one key from another."""
    results = [
        await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="key"),
        await client.enqueue(reply, Message("b"), tenant="globex", idempotency_key="key"),
        await client.enqueue(export, Message("c"), tenant="acme", idempotency_key="key"),
        await client.enqueue(reply, Message("d"), tenant="acme", idempotency_key="KEY"),
        await client.enqueue(reply, Message("e"), tenant="acme", idempotency_key="kéy"),
        await client.enqueue(reply, Message("f"), tenant="Acme", idempotency_key="key"),
        await client.enqueue(reply, Message("g"), idempotency_key="key"),
    ]
    assert not any(result.replayed for result in results)


async def test_each_tenant_finds_its_own_job_by_the_key(client: Client) -> None:
    acme = await client.enqueue(reply, Message("a"), tenant="acme", idempotency_key="key")
    globex = await client.enqueue(reply, Message("b"), tenant="globex", idempotency_key="key")
    nobody = await client.enqueue(reply, Message("c"), idempotency_key="key")
    other_kind = await client.enqueue(export, Message("d"), tenant="acme", idempotency_key="key")

    async def found(kind: str = "reply", key: str = "key", tenant: str | None = None) -> str | None:
        job = await client.find(kind, idempotency_key=key, tenant=tenant)
        return None if job is None else job.id

    assert await found(tenant="acme") == acme.job_id
    assert await found(tenant="globex") == globex.job_id
    assert await found() == nobody.job_id
    assert await found(kind="export", tenant="acme") == other_kind.job_id
    assert await found(kind="export", tenant="globex") is None
    assert await found(key="KEY", tenant="acme") is None
    for lost in ("", "key "):
        with pytest.raises(InvalidJobError):
            await found(key=lost, tenant="acme")


async def test_migrating_from_two_processes_at_once_is_safe(database: Database) -> None:
    async with Client.connect(database.url) as first, Client.connect(database.url) as second:
        await asyncio.gather(first.migrate(), second.migrate())
        await first.migrate()
        await second.enqueue(reply, Message("hi"), tenant="acme")
