"""Numbered pages of a list, in any order and for any time, on every database."""

from collections.abc import Sequence
from datetime import timedelta

import pytest

from fairlane import ALL, Client, Job, JobSort, JobState, Settings
from fairlane.domain.jobs.ports import JobStore, Settlement
from fairlane.errors import InvalidJobError
from fairlane.infrastructure.persistence import list_queries
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.jobs import Message, export, reply


@pytest.fixture
def queue(store: JobStore) -> Client:
    """A client whose jobs are submitted when the test says."""
    return Client(store, Settings())


async def submit(queue: Client, clock: ManualClock, count: int) -> list[str]:
    """Submit one job every ten minutes."""
    submitted: list[str] = []
    for _ in range(count):
        submitted.append((await queue.enqueue(reply, Message("hi"))).job_id)
        clock.advance(600)
    return submitted


def ids(jobs: Sequence[Job]) -> list[str]:
    return [job.id for job in jobs]


async def test_pages_hold_every_job_once_in_both_directions(
    queue: Client, clock: ManualClock
) -> None:
    oldest_first = await submit(queue, clock, 7)
    for descending in (True, False):
        pages = [await queue.page(n, limit=3, descending=descending) for n in (1, 2, 3)]
        listed = [job.id for page in pages for job in page.jobs]
        assert listed == (oldest_first[::-1] if descending else oldest_first)
        assert {(page.total, page.more) for page in pages} == {(7, False)}
    beyond = await queue.page(4, limit=3)
    assert (beyond.jobs, beyond.total) == ((), 7)
    with pytest.raises(InvalidJobError):
        await queue.page(0)


async def test_only_jobs_submitted_in_the_chosen_time_are_listed_and_counted(
    queue: Client, clock: ManualClock
) -> None:
    began = clock.now
    submitted = await submit(queue, clock, 60)
    since, until = began + timedelta(minutes=100), began + timedelta(minutes=300)
    wanted = submitted[10:30][::-1]
    assert ids((await queue.page(since=since, until=until)).jobs) == wanted
    assert ids(await queue.jobs(since=since, until=until)) == wanted
    assert ids((await queue.page(since=since, limit=100)).jobs) == submitted[10:][::-1]
    assert ids((await queue.page(until=until, limit=100)).jobs) == submitted[:30][::-1]
    counts = await queue.counts(tenant=ALL, since=since, until=until)
    assert counts[JobState.WAITING] == 20
    assert (await queue.page(since=clock.now + timedelta(days=1))).total == 0
    assert (await queue.page(until=began)).total == 0
    with pytest.raises(InvalidJobError, match="time zone"):
        await queue.counts(until=began.replace(tzinfo=None))
    with pytest.raises(InvalidJobError, match="time zone"):
        await queue.page(since=began.replace(tzinfo=None))


async def test_times_are_found_after_the_clock_was_set_back(
    queue: Client, clock: ManualClock
) -> None:
    submitted = await submit(queue, clock, 40)
    clock.advance(-630)
    early = (await queue.enqueue(reply, Message("hi"))).job_id
    since = clock.now
    listed = await queue.page(since=since, limit=100)
    assert set(ids(listed.jobs)) == {early, submitted[-1]}


async def started(store: JobStore, job_id: str) -> Job:
    job = await claim_one(store, job_id, lease_seconds=3600)
    assert job is not None
    return job


async def test_the_whole_list_is_ordered_by_the_chosen_column(
    queue: Client, clock: ManualClock
) -> None:
    async def add(name: str, tenant: str | None, owner: str | None) -> str:
        definition = export if name == "export" else reply
        added = await queue.enqueue(definition, Message("hi"), tenant=tenant, owner=owner)
        clock.advance(60)
        return added.job_id

    first = await add("reply", "globex", None)
    second = await add("export", None, "ada")
    third = await add("reply", "acme", "bob")
    done = await started(queue.store, first)
    clock.advance(60)
    running = await started(queue.store, third)
    clock.advance(60)
    assert await settle_one(queue.store, done, Settlement(state=JobState.SUCCEEDED))
    assert running.state is JobState.RUNNING

    async def ordered(sort: JobSort, *, descending: bool = False) -> list[str]:
        pages = [
            await queue.page(n, tenant=ALL, sort=sort, descending=descending, limit=1)
            for n in (1, 2, 3)
        ]
        return [ids(page.jobs)[0] for page in pages]

    assert await ordered(JobSort.SUBMITTED) == [first, second, third]
    assert await ordered(JobSort.TENANT) == [third, first, second]
    assert await ordered(JobSort.TENANT, descending=True) == [first, third, second]
    assert await ordered(JobSort.OWNER) == [second, third, first]
    assert await ordered(JobSort.OWNER, descending=True) == [third, second, first]
    assert await ordered(JobSort.KIND) == [second, third, first]
    assert await ordered(JobSort.STATE) == [second, third, first]
    assert await ordered(JobSort.ATTEMPTS) == [second, third, first]
    assert await ordered(JobSort.TIME) == [second, third, first]
    assert await ordered(JobSort.TIME, descending=True) == [first, third, second]


async def test_longer_list_says_that_it_has_more(
    queue: Client, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(list_queries, "JOBS_ORDERED", 4)
    submitted = await submit(queue, clock, 6)
    newest = submitted[:1:-1]
    first, second = [await queue.page(n, limit=3) for n in (1, 2)]
    assert ids(first.jobs) + ids(second.jobs) == newest
    assert (second.total, second.more) == (4, True)
    by_kind = await queue.page(sort=JobSort.KIND)
    assert ids(by_kind.jobs) == newest


@pytest.mark.parametrize("descending", [True, False])
async def test_search_that_takes_too_long_says_how_far_it_came(
    queue: Client, clock: ManualClock, monkeypatch: pytest.MonkeyPatch, *, descending: bool
) -> None:
    submitted = await submit(queue, clock, 9)
    monkeypatch.setattr(list_queries, "JOBS_SEARCHED_AT_ONCE", 3)
    whole = await queue.page(kind="reply", descending=descending)
    assert (whole.total, whole.searched_to) == (9, None)
    monkeypatch.setattr(list_queries, "SEARCH_SECONDS", 0)
    found: list[str] = []
    since, until = None, None
    for _ in range(3):
        page = await queue.page(kind="reply", descending=descending, since=since, until=until)
        found += ids(page.jobs)
        if descending:
            until = page.searched_to
        else:
            since = page.searched_to
    assert page.searched_to is None
    assert found == (submitted[::-1] if descending else submitted)
