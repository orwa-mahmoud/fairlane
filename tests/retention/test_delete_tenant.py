"""Deleting a tenant leaves nothing of it and touches nobody else, on every database."""

import asyncio
from typing import Any

import pytest

from fairlane import Client, JobContext, JobRegistry, Publish, RefusalReason, TenantDeletion
from fairlane.application.worker import UPKEEP_PAUSE_SECONDS
from fairlane.domain.bridges.brokers import Delivery
from fairlane.domain.bridges.refusals import MessageRefusedError
from fairlane.domain.jobs.entities import Job, JobState, JobSubmission
from fairlane.domain.jobs.ports import JobStore, OperatorAction, Settlement
from fairlane.domain.schedules.entities import Schedule
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.errors import InvalidJobError
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database
from support.jobs import Message
from support.workers import DEADLINE_SECONDS, running, until

ORLA = OperatorAction(actor="orla")
TABLES = (
    "jobs",
    "history",
    "idempotency_keys",
    "schedules",
    "tenants",
    "events",
    "refused_messages",
)


def submission(tenant: str | None, key: str, **options: Any) -> JobSubmission:
    values = {"kind": "reply", "payload": "{}", "idempotency_key": f"{tenant}-{key}"}
    return JobSubmission(tenant=tenant, **(values | options))


async def start(store: JobStore, tenant: str | None, key: str) -> Job:
    submitted = await store.enqueue(submission(tenant, key))
    job = await claim_one(store, submitted.job_id)
    assert job is not None
    return job


async def fill(store: JobStore, clock: ManualClock, tenant: str | None) -> None:
    """Give a tenant a job in every state but running, two steps, and a schedule."""
    for state in (JobState.SUCCEEDED, JobState.FAILED, JobState.UNCERTAIN, JobState.RETRYING):
        job = await start(store, tenant, state)
        if state in (JobState.SUCCEEDED, JobState.UNCERTAIN):
            await store.finish_step(job, "charge", '"private"')
        assert await settle_one(store, job, Settlement(state=state, retry_after_seconds=60))
    cancelled = await store.enqueue(submission(tenant, "cancelled", publish=Publish.OUTCOME))
    await store.cancel(cancelled.job_id, tenant=tenant, action=ORLA)
    await store.enqueue(submission(tenant, "waiting", lane="heavy", ordering_key="chat"))
    await store.enqueue(submission(tenant, "scheduled", due_at=clock.now.replace(year=2100)))
    refusal = MessageRefusedError(RefusalReason.INVALID_DATA, "No text.", tenant=tenant)
    message = Delivery(body=b"private", position=f"orders/{tenant}")
    await store.refuse("orders", message, refusal, keep_content=True)
    daily = Recurrence.parse("0 9 * * *", "UTC")
    await store.put_schedule(
        Schedule(
            name="daily",
            recurrence=daily,
            submission=JobSubmission(tenant=tenant, kind="reply", payload="{}"),
        )
    )


FILLED = TenantDeletion(jobs=7, steps=2, history=5, keys=7, schedules=1, events=1, refused=1)


async def rows_of(database: Database, tenant: str) -> dict[str, list[tuple[Any, ...]]]:
    """Read every row of a tenant, whose steps are found through its jobs."""
    of_tenant = f" WHERE tenant = '{tenant}'"
    owned = {
        table: await database.rows("".join(("SELECT * FROM fairlane_", table, of_tenant)))
        for table in TABLES
    }
    owned["steps"] = await database.rows(
        "".join(
            (
                "SELECT * FROM fairlane_steps WHERE job_id IN (SELECT id FROM fairlane_jobs",
                of_tenant,
                ")",
            )
        )
    )
    return {table: sorted(rows, key=str) for table, rows in owned.items()}


async def left_of_acme(database: Database) -> int:
    """Count its rows, and the steps that no job owns any more."""
    owned = await rows_of(database, "acme")
    lost = await database.rows(
        "SELECT * FROM fairlane_steps WHERE job_id NOT IN (SELECT id FROM fairlane_jobs)"
    )
    return sum(len(rows) for rows in owned.values()) + len(lost)


async def test_everything_of_one_tenant_goes_and_all_else_stays(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    for tenant in ("acme", "globex", None):
        await fill(store, clock, tenant)
    before = [await rows_of(database, tenant) for tenant in ("globex", "")]
    assert await store.preview_tenant_deletion("acme") == FILLED
    assert await store.delete_tenant("acme", action=ORLA) == FILLED
    assert await left_of_acme(database) == 0
    assert [await rows_of(database, tenant) for tenant in ("globex", "")] == before
    assert await store.delete_tenant("acme", action=ORLA) == TenantDeletion()


async def test_deletion_that_stopped_anywhere_is_finished_by_the_next(
    store: JobStore, clock: ManualClock, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    inner: Any = store
    transact = inner._transact
    left = 0

    async def fail_later(work: Any, **options: Any) -> Any:
        nonlocal left
        left -= 1
        if left < 0:
            raise ConnectionError("The connection was lost.")
        return await transact(work, **options)

    stopped = 0
    while True:
        await fill(store, clock, "acme")
        with monkeypatch.context() as patch:
            patch.setattr(store, "_transact", fail_later)
            left = stopped
            try:
                await store.delete_tenant("acme", action=ORLA)
            except ConnectionError:
                stopped += 1
            else:
                break
        await store.delete_tenant("acme", action=ORLA)
        assert await left_of_acme(database) == 0
    assert stopped > 5


async def test_running_job_is_asked_to_stop_and_deleted_later(
    store: JobStore, database: Database
) -> None:
    job = await start(store, "acme", "k")
    assert (await store.preview_tenant_deletion("acme")) == TenantDeletion(left=1)
    for _ in range(2):
        assert (await store.delete_tenant("acme", action=ORLA)).left == 1
        assert await store.cancel_requests("w") == [job.id]
        # It was asked once, and its key still refuses a duplicate.
        assert len(await store.history(job.id, tenant="acme")) == 1
        assert (await store.enqueue(submission("acme", "k"))).job_id == job.id
    assert await settle_one(store, job, Settlement(state=JobState.RETRYING))
    gone = await store.delete_tenant("acme", action=ORLA)
    assert gone == TenantDeletion(jobs=1, history=2, keys=1)
    assert await left_of_acme(database) == 0


async def test_job_of_a_lost_worker_is_deleted_at_once(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    job = await start(store, "acme", "k")
    await store.start_step(job, "charge")
    clock.advance(60)
    assert (await store.delete_tenant("acme", action=ORLA)).left == 0
    assert await left_of_acme(database) == 0


async def test_many_jobs_are_deleted_in_several_transactions(
    store: JobStore, database: Database
) -> None:
    for number in range(450):
        submitted = await store.enqueue(submission("acme", f"k{number}"))
        await store.cancel(submitted.job_id, tenant="acme", action=ORLA)
    gone = await store.delete_tenant("acme", action=ORLA)
    assert gone == TenantDeletion(jobs=450, history=450, keys=450)
    assert await left_of_acme(database) == 0


async def test_handler_is_stopped_so_that_its_tenant_can_go(client: Client) -> None:
    jobs = JobRegistry()
    began = asyncio.Event()

    @jobs.job("hang", Message)
    async def hang(_: JobContext, __: Message) -> None:
        began.set()
        await asyncio.Event().wait()

    async def gone() -> bool:
        return not (await client.delete_tenant("acme", actor="orla")).left

    await client.enqueue(hang, Message("a"), tenant="acme")
    async with asyncio.timeout(DEADLINE_SECONDS), running(client, jobs, poll_seconds=60):
        await began.wait()
        await asyncio.sleep(4 * UPKEEP_PAUSE_SECONDS)  # The look after the submission is over.
        await until(gone)
    assert await client.preview_tenant_deletion("acme") == TenantDeletion()


async def test_deletion_needs_the_name_of_a_tenant(client: Client) -> None:
    """No name means the work without a tenant elsewhere, which this must never delete."""
    names: tuple[Any, ...] = (None, "")
    for name in names:
        with pytest.raises(InvalidJobError):
            await client.delete_tenant(name, actor="orla")
