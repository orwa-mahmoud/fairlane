"""Finding the jobs that changed, whichever process changed them."""

from collections.abc import Sequence
from datetime import datetime, timedelta

import pytest

from fairlane.domain.jobs.changes import ChangeFinder
from fairlane.domain.jobs.entities import JobState, JobSubmission, Lane, Progress
from fairlane.domain.jobs.ports import JobStore, OperatorAction, Settlement, WorkFilter
from fairlane.errors import StoreBusyError
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database

OPERATOR = OperatorAction(actor="orla")


def submission(*, due_at: datetime | None = None) -> JobSubmission:
    return JobSubmission(kind="reply", payload="{}", tenant="acme", owner="user-17", due_at=due_at)


async def found(finder: ChangeFinder) -> Sequence[tuple[str, JobState]]:
    return [(change.job_id, change.state) for change in await finder.find()]


async def test_every_kind_of_change_is_found_once(store: JobStore, other_store: JobStore) -> None:
    before = (await store.enqueue(submission())).job_id
    finder = other_store.change_finder()
    assert await finder.find() == ()

    job_id = (await store.enqueue(submission())).job_id
    (change,) = await finder.find()
    assert (change.job_id, change.kind, change.state) == (job_id, "reply", JobState.WAITING)
    assert (change.tenant, change.owner) == ("acme", "user-17")

    job = await claim_one(store, job_id, owner="worker", lease_seconds=60)
    assert job is not None
    assert await found(finder) == [(job_id, JobState.RUNNING)]
    await store.save_progress([(job, Progress(percent=40))])
    assert await found(finder) == [(job_id, JobState.RUNNING)]
    await store.renew([job], lease_seconds=60)
    assert await found(finder) == []
    await store.cancel(job_id, tenant="acme", action=OPERATOR)
    assert await found(finder) == [(job_id, JobState.RUNNING)]
    await settle_one(store, job, Settlement(state=JobState.FAILED, error="Broken"))
    assert await found(finder) == [(job_id, JobState.FAILED)]
    await store.retry(job_id, tenant="acme", generation=job.generation, action=OPERATOR)
    assert await found(finder) == [(job_id, JobState.WAITING)]

    await store.cancel(before, tenant="acme", action=OPERATOR)
    assert await found(finder) == [(before, JobState.CANCELLED)]
    assert await found(finder) == []


async def test_job_is_found_once_when_its_worker_is_lost(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    job_id = (await store.enqueue(submission())).job_id
    await claim_one(store, job_id, lease_seconds=60)
    finder = other_store.change_finder()
    await finder.find()
    assert await found(finder) == []
    clock.advance(60)
    assert await found(finder) == [(job_id, JobState.RUNNING)]
    assert await found(finder) == []


async def test_delayed_job_is_found_when_it_starts_to_wait(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    job_id = (await store.enqueue(submission(due_at=clock.now + timedelta(seconds=5)))).job_id
    finder = other_store.change_finder()
    await finder.find()
    clock.advance(6)
    assert await found(finder) == []
    await store.ready(WorkFilter(lanes=[Lane.STANDARD], kinds=[[("reply", 1)]]))
    assert await found(finder) == [(job_id, JobState.WAITING)]


@pytest.mark.parametrize("looks_between", [True, False])
async def test_every_delayed_job_is_found_once_when_too_many_are_due_to_watch(
    store: JobStore, other_store: JobStore, clock: ManualClock, looks_between: bool
) -> None:
    due_at = clock.now + timedelta(seconds=5)
    job_ids = [(await store.enqueue(submission(due_at=due_at))).job_id for _ in range(501)]
    finder = other_store.change_finder()
    await finder.find()
    clock.advance(6)
    seen: list[str] = []
    for _ in range(2):  # One round lets 500 delayed jobs wait.
        await store.ready(WorkFilter(lanes=[Lane.STANDARD], kinds=[[("reply", 1)]]))
        if looks_between:
            seen += [change.job_id for change in await finder.find()]
    seen += [change.job_id for change in await finder.find()]
    assert sorted(seen) == sorted(job_ids)
    assert await found(finder) == []


async def test_delayed_job_is_found_after_a_long_time_without_a_look(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    """The database may be out of reach for longer than the looks watch ahead."""
    job_id = (await store.enqueue(submission(due_at=clock.now + timedelta(seconds=30)))).job_id
    finder = other_store.change_finder()
    await finder.find()
    clock.advance(60)
    await store.ready(WorkFilter(lanes=[Lane.STANDARD], kinds=[[("reply", 1)]]))
    assert await found(finder) == [(job_id, JobState.WAITING)]
    assert await found(finder) == []


@pytest.mark.engine("postgres", "mysql", "sqlserver")
async def test_job_committed_after_a_later_one_is_found(
    store: JobStore, other_store: JobStore, database: Database
) -> None:
    """Its transaction took the smaller number first and stayed open. SQLite has one writer."""
    await store.enqueue(submission())  # The tenant's first job would make the second one wait.
    finder = other_store.change_finder()
    await finder.find()
    slow = await database.begin()
    try:
        first = await store.enqueue(submission(), connection=slow.connection)
        second = await store.enqueue(submission())
        assert await found(finder) == [(second.job_id, JobState.WAITING)]
        await slow.commit()
    finally:
        await slow.close()
    assert await found(finder) == [(first.job_id, JobState.WAITING)]
    assert await found(finder) == []


@pytest.mark.engine("postgres", "mysql", "sqlserver")
async def test_job_committed_after_many_later_ones_is_found(
    store: JobStore, other_store: JobStore, database: Database
) -> None:
    """One look reads them all, and the smaller number is still missing at the end of it."""
    await store.enqueue(submission())
    finder = other_store.change_finder()
    await finder.find()
    slow, many = await database.begin(), await database.begin()
    try:
        first = await store.enqueue(submission(), connection=slow.connection)
        later = [await store.enqueue(submission(), connection=many.connection) for _ in range(600)]
        await many.commit()
        assert len(await finder.find()) == len(later)
        await slow.commit()
    finally:
        await many.close()
        await slow.close()
    assert await found(finder) == [(first.job_id, JobState.WAITING)]


async def test_what_a_failed_look_missed_is_found_by_the_next(
    store: JobStore, other_store: JobStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    finder = other_store.change_finder()
    await finder.find()
    job_id = (await store.enqueue(submission())).job_id
    with monkeypatch.context() as patched:

        async def fail(*_: object) -> int:
            raise StoreBusyError("The database went away in the middle of the look.")

        patched.setattr(finder, "_now", fail)
        with pytest.raises(StoreBusyError):
            await finder.find()
    assert await found(finder) == [(job_id, JobState.WAITING)]
