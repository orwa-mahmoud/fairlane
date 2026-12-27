"""PostgreSQL shows a guarded user only the tenant that its transaction names."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

from fairlane import (
    ALL,
    Client,
    JobContext,
    JobRegistry,
    JobState,
    Publish,
    RefusalReason,
    Resources,
    Retention,
    Settings,
    TenantGuard,
    TenantRule,
    Worker,
)
from fairlane.domain.bridges.brokers import Delivery
from fairlane.domain.bridges.refusals import MessageRefusedError
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.scheduling.ports import SchedulingPolicy
from fairlane.domain.workers import WorkerReport
from fairlane.errors import ConfigurationError, JobFailedError, StoreError
from fairlane.infrastructure.persistence import schema
from support.claims import claim_one, settle_one
from support.jobs import Message, registry, reply
from support.postgres import PostgresDatabase
from support.workers import finished, own, running

SETTING = "app.tenant"
TENANTS = ("acme", "globex")
GUARDED = (*schema.TABLES_WITH_TENANT, *schema.TABLES_OF_JOBS)
told = JobRegistry().describe("reply", Message, publish=Publish.OUTCOME)
"""The same job, whose end is also told to a broker."""
EVERYTHING = Retention(succeeded_days=0, failed_days=0, history_days=0, key_days=0)


@pytest_asyncio.fixture
async def app_user(client: Client, database: PostgresDatabase) -> AsyncIterator[tuple[str, str]]:
    """A user of the application, by name and URL. It does not own the tables."""
    name = f"fairlane_app_{uuid4().hex}"
    url = await database.create_user(name)
    yield name, url
    await database.drop_user(name)


async def guard(client: Client, app_user: tuple[str, str], *, unset_means_all: bool) -> Client:
    """Guard the application's user and return a client that connects as that user."""
    name, url = app_user
    await client.migrate(
        guard=TenantGuard(user=name, setting=SETTING, unset_means_all=unset_means_all)
    )
    return Client.connect(url)


@asynccontextmanager
async def transaction(url: str, tenant: str | None) -> AsyncIterator[Any]:
    """Open a transaction of the application, which may name its tenant."""
    connection = await asyncpg.connect(url)
    try:
        async with connection.transaction():
            if tenant is not None:
                await connection.execute("SELECT set_config($1, $2, true)", SETTING, tenant)
            yield connection
    finally:
        await connection.close()


async def tenants_seen(url: str, tenant: str | None) -> dict[str, set[str]]:
    """Read every guarded table with plain SQL, and tell whose rows it shows."""
    seen = {}
    async with transaction(url, tenant) as connection:
        for table in GUARDED:
            column = "tenant" if table in schema.TABLES_WITH_TENANT else "name"
            rows = await connection.fetch(" ".join(("SELECT", column, "FROM", table)))
            seen[table] = {row[column] for row in rows}
    return seen


async def fill(client: Client) -> None:
    """Give each tenant, and the work without one, a row in every table."""
    limits: dict[str | None, TenantRule | None] = {}
    for tenant in (*TENANTS, None):
        key = tenant or ""
        submitted = await client.enqueue(
            told, Message("a"), tenant=tenant, idempotency_key="k", priority=9
        )
        job = await claim_one(client.store, submitted.job_id)
        assert job is not None
        await client.store.finish_step(job, key, "null")
        assert await settle_one(client.store, job, Settlement(state=JobState.FAILED))
        await client.schedule(
            reply, Message("a"), name="daily", tenant=tenant, rule="0 9 * * *", zone="UTC"
        )
        refusal = MessageRefusedError(RefusalReason.INVALID_DATA, "No text.", tenant=tenant)
        message = Delivery(body=b"{}", position=key)
        await client.store.refuse("orders", message, refusal, keep_content=True)
        limits[tenant] = TenantRule(jobs=2)
    report = WorkerReport(
        name="w",
        running=0,
        stopping=False,
        capacity=Settings().capacity,
        used={},
        used_by_compute=Resources(),
        tenant_rule=None,
        tenant_rules=limits,
        demands={},
    )
    await client.store.report_worker(report, next_in_seconds=60)


def everywhere(*tenants: str) -> dict[str, set[str]]:
    return {table: set(tenants) for table in GUARDED}


@pytest.mark.parametrize("unset_means_all", [False, True])
async def test_plain_sql_sees_the_named_tenant_in_every_table(
    client: Client, app_user: tuple[str, str], unset_means_all: bool
) -> None:
    await fill(client)
    _, url = app_user
    all_rows = everywhere(*TENANTS, "")
    assert await tenants_seen(url, "acme") == all_rows  # Without the option nothing changes.
    await (await guard(client, app_user, unset_means_all=unset_means_all)).close()
    assert await tenants_seen(url, "acme") == everywhere("acme")
    for unset in (None, ""):
        assert await tenants_seen(url, unset) == (all_rows if unset_means_all else everywhere())


async def test_no_rule_exists_without_the_option(
    client: Client, database: PostgresDatabase
) -> None:
    await client.migrate()
    assert (
        await database.rows(
            "SELECT relname FROM pg_class c WHERE relnamespace = current_schema()::regnamespace"
            " AND (relrowsecurity OR EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = c.oid))"
        )
        == []
    )


async def test_every_table_says_whether_it_holds_rows_of_a_tenant(
    client: Client, database: PostgresDatabase
) -> None:
    """A new table without a rule would show a guarded user the rows of every tenant."""
    found = await database.rows(
        "SELECT table_name, bool_or(column_name = 'tenant') FROM information_schema.columns"
        " WHERE table_schema = current_schema() GROUP BY table_name"
    )
    assert {table for table, _ in found} == {*GUARDED, *schema.SHARED_TABLES}
    assert {table for table, named in found if named} == set(schema.TABLES_WITH_TENANT)


async def test_later_migrate_adds_the_rule_to_a_table_without_it(
    client: Client, database: PostgresDatabase, app_user: tuple[str, str]
) -> None:
    await fill(client)
    await (await guard(client, app_user, unset_means_all=False)).close()
    rules = "SELECT oid, polname, polrelid FROM pg_policy WHERE polrelid IN (SELECT oid FROM"
    rules += " pg_class WHERE relnamespace = current_schema()::regnamespace) ORDER BY oid"
    complete = await database.rows(rules)
    await client.migrate()
    assert await database.rows(rules) == complete  # Nothing was missing, so nothing was locked.
    # As a table that a later release creates.
    owner = await asyncpg.connect(database.url)
    for (name,) in await database.rows(
        "SELECT polname FROM pg_policy WHERE polrelid = 'fairlane_steps'::regclass"
    ):
        await owner.execute(f"DROP POLICY {name} ON fairlane_steps")
    await owner.execute("ALTER TABLE fairlane_steps DISABLE ROW LEVEL SECURITY")
    await owner.close()
    assert (await tenants_seen(app_user[1], "acme"))["fairlane_steps"] == {*TENANTS, ""}
    await client.migrate()
    assert await tenants_seen(app_user[1], "acme") == everywhere("acme")


async def test_guard_can_change_and_holds_for_several_users(
    client: Client, database: PostgresDatabase, app_user: tuple[str, str]
) -> None:
    await fill(client)
    await (await guard(client, app_user, unset_means_all=False)).close()
    second = f"fairlane_app_{uuid4().hex}"
    url = await database.create_user(second)
    try:
        await client.migrate(guard=TenantGuard(user=second, setting=SETTING, unset_means_all=True))
        assert await tenants_seen(url, None) == everywhere(*TENANTS, "")
        assert await tenants_seen(app_user[1], None) == everywhere()
        await client.migrate(guard=TenantGuard(user=second, setting=SETTING))
        assert await tenants_seen(url, None) == everywhere()
        assert await tenants_seen(url, "globex") == everywhere("globex")
    finally:
        await database.drop_user(second)


async def test_job_saved_for_the_named_tenant_runs_and_another_is_refused(
    client: Client, app_user: tuple[str, str]
) -> None:
    async with await guard(client, app_user, unset_means_all=False) as app:
        async with transaction(app_user[1], "acme") as connection:
            saved = await app.enqueue(
                reply, Message("a"), tenant="acme", idempotency_key="k", connection=connection
            )
        with pytest.raises(StoreError, match="does not name the tenant"):
            async with transaction(app_user[1], "acme") as connection:
                await app.enqueue(reply, Message("a"), tenant="globex", connection=connection)
        async with running(client, registry):
            assert (await finished(app, saved.job_id)).state is JobState.SUCCEEDED
    assert await client.jobs(tenant="globex") == []


async def test_client_of_a_guarded_user_works_for_the_tenant_of_each_call(
    client: Client, app_user: tuple[str, str]
) -> None:
    jobs = JobRegistry()

    @jobs.job("fails", Message, max_attempts=1)
    async def fails(context: JobContext, payload: Message) -> None:
        raise JobFailedError("no")

    await fill(client)
    async with await guard(client, app_user, unset_means_all=False) as app:
        for tenant in TENANTS:
            assert {job.submission.tenant for job in await app.jobs(tenant=tenant)} == {tenant}
            assert (await app.page(tenant=tenant, since=yesterday())).total == 1
            assert (await app.counts(tenant=tenant))[JobState.FAILED] == 1
            assert sum(each.failed for each in await app.activity(tenant=tenant)) == 1
            waiting = await app.enqueue(
                reply, Message("b"), tenant=tenant, idempotency_key="b", ordering_key="chat"
            )
            found = await app.find("reply", idempotency_key="b", tenant=tenant)
            assert found is not None
            assert found.id == waiting.job_id
            blocked = await app.enqueue(reply, Message("c"), tenant=tenant, ordering_key="chat")
            answer = await app.explain(blocked.job_id, tenant=tenant)
            assert answer.blocked_by == waiting.job_id
            cancelled = await app.cancel(waiting.job_id, tenant=tenant, actor="orla")
            assert cancelled.state is JobState.CANCELLED
            assert await app.history(waiting.job_id, tenant=tenant)
            assert await app.get(waiting.job_id, tenant="initech") is None
            await app.cancel(blocked.job_id, tenant=tenant, actor="orla")

            failing = await app.enqueue(fails, Message("a"), tenant=tenant)
            async with running(client, jobs):
                failed = await finished(app, failing.job_id, tenant=tenant)
            retried = await app.retry(failed, actor="orla")
            assert retried.state is JobState.WAITING

            assert [s.schedule.name for s in await app.schedules(tenant=tenant)] == ["daily"]
            await app.schedule(
                reply, Message("a"), name="weekly", tenant=tenant, rule="0 9 * * 1", zone="UTC"
            )
            await app.pause_schedule("weekly", tenant=tenant)
            await app.run_schedule("weekly", tenant=tenant, actor="orla")
            await app.delete_schedule("weekly", tenant=tenant)


def yesterday() -> datetime:
    return datetime.now(UTC) - timedelta(days=1)


async def test_guarded_user_deletes_the_steps_with_their_jobs(
    client: Client, database: PostgresDatabase, app_user: tuple[str, str]
) -> None:
    await fill(client)
    async with await guard(client, app_user, unset_means_all=False) as app:
        assert (await app.preview_cleanup(EVERYTHING, tenant="acme")).failed == 1
        assert (await app.clean_up(EVERYTHING, tenant="acme")).failed == 1
        assert (await app.delete_tenant("globex", actor="orla")).steps == 1
    assert await database.rows("SELECT name FROM fairlane_steps") == [("",)]
    assert await database.rows("SELECT tenant FROM fairlane_worker_tenants ORDER BY tenant") == [
        ("",),
        ("acme",),
    ]


async def test_work_that_a_guarded_user_cannot_see_is_an_error_and_not_an_empty_answer(
    client: Client, app_user: tuple[str, str]
) -> None:
    await fill(client)
    async with await guard(client, app_user, unset_means_all=False) as app:
        for hidden in (ALL, None):
            with pytest.raises(ConfigurationError, match="one tenant at a time"):
                await app.jobs(tenant=hidden)
        with pytest.raises(ConfigurationError, match="one tenant at a time"):
            await app.enqueue(reply, Message("a"))
        with pytest.raises(ConfigurationError, match="need another user"):
            await Worker(app, registry, settings=own(app)).run()


async def test_one_user_serves_the_application_and_the_workers(
    client: Client, app_user: tuple[str, str]
) -> None:
    async with await guard(client, app_user, unset_means_all=True) as app:
        limited = SchedulingPolicy(tenant_rule=lambda _: TenantRule(jobs=1))
        async with running(app, registry, policy=limited):
            for tenant in (*TENANTS, None):
                submitted = await app.enqueue(reply, Message("a"), tenant=tenant)
                job = await app.wait(submitted.job_id, tenant=tenant, timeout_seconds=10)
                assert job.state is JobState.SUCCEEDED
        assert len(await app.jobs(tenant=ALL)) == 3
        async with transaction(app_user[1], "acme") as connection:
            assert await connection.fetchval("SELECT count(*) FROM fairlane_jobs") == 1


async def test_user_that_postgres_would_not_guard_is_refused(
    client: Client, database: PostgresDatabase
) -> None:
    ((owner,),) = await database.rows("SELECT current_user::text")
    with pytest.raises(ConfigurationError, match="would not guard"):
        await client.migrate(guard=TenantGuard(user=owner, setting=SETTING))
    with pytest.raises(ConfigurationError, match=r"has no user 'nobody\?'"):
        await client.migrate(guard=TenantGuard(user="nobody?", setting=SETTING))
