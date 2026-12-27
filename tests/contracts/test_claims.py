"""Claiming, ordering and fencing, on every database."""

import asyncio
from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest

from fairlane import Client
from fairlane.domain.jobs.entities import (
    MAX_COUNT,
    Job,
    JobEvent,
    JobState,
    JobSubmission,
    Lane,
    Progress,
)
from fairlane.domain.jobs.ports import (
    JobQuery,
    JobStore,
    OperatorAction,
    PageQuery,
    Settlement,
    WorkFilter,
)
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import TenantRule
from fairlane.errors import InvalidTransitionError, StoreBusyError, StoreError
from fairlane.infrastructure.persistence.sql_store import SqlStore
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database

EVERYTHING = WorkFilter(lanes=list(Lane), kinds=[[("reply", 1)]])
IN_TURNS = replace(EVERYTHING, by_tenant=True)
LEASE = 30.0
DONE = Settlement(state=JobState.SUCCEEDED, result="null")


async def add(store: JobStore, connection: object | None = None, **options: Any) -> str:
    submission = JobSubmission(**({"tenant": "acme", "kind": "reply", "payload": "{}"} | options))
    return (await store.enqueue(submission, connection=connection)).job_id


async def add_many(
    store: JobStore, database: Database, options: Iterable[Mapping[str, Any]]
) -> list[str]:
    """Submit many jobs quickly, in one transaction."""
    transaction = await database.begin()
    jobs = [await add(store, transaction.connection, **each) for each in options]
    await transaction.commit()
    await transaction.close()
    return jobs


async def ready_ids(store: JobStore, work: WorkFilter = EVERYTHING) -> list[str]:
    view = await store.ready(work)
    return [c.job_id for c in sorted(view.candidates, key=lambda c: c.sequence)]


async def claim(store: JobStore, job_id: str, owner: str = "worker", **options: Any) -> Job:
    job = await claim_one(store, job_id, owner=owner, lease_seconds=LEASE, **options)
    assert job is not None
    return job


async def state(store: JobStore, job_id: str) -> JobState:
    job = await store.get(job_id, tenant="acme")
    assert job is not None
    return job.state


async def test_jobs_of_very_many_tenants_with_keys_are_found_together(
    store: JobStore, database: Database
) -> None:
    options = [
        {"tenant": f"{lane}-{number}", "lane": lane, "ordering_key": "chat"}
        for lane in Lane
        for number in range(170)
    ]
    jobs = await add_many(store, database, options)
    view = await store.ready(EVERYTHING, room=len(jobs))
    assert {candidate.job_id for candidate in view.candidates} == set(jobs)


async def test_competing_workers_claim_each_job_once(
    store: JobStore, other_store: JobStore
) -> None:
    jobs = [await add(store, tenant=f"tenant-{number % 3}") for number in range(12)]
    claims = await asyncio.gather(
        *(
            claim_one(contender, job_id, owner="same-name")
            for job_id in jobs
            for contender in (store, other_store)
        )
    )
    winners = [job.id for job in claims if job is not None]
    assert sorted(winners) == sorted(jobs)


async def test_one_conversation_never_overlaps_and_others_progress(
    store: JobStore, other_store: JobStore
) -> None:
    first, second, third = [await add(store, ordering_key="chat") for _ in range(3)]
    unrelated = await add(store, ordering_key="other")
    same_key_elsewhere = await add(store, tenant="globex", ordering_key="chat")
    assert await ready_ids(store) == [first, unrelated, same_key_elsewhere]
    raced = await asyncio.gather(
        *(
            claim_one(contender, job_id)
            for job_id in (third, second, first)
            for contender in (store, other_store)
        )
    )
    running = [job for job in raced if job is not None]
    assert [job.id for job in running] == [first]
    await claim(store, unrelated)
    assert await settle_one(store, running[0], DONE)
    assert await ready_ids(store) == [second, same_key_elsewhere]


async def test_retry_keeps_its_place_in_the_conversation(
    store: JobStore, clock: ManualClock
) -> None:
    first = await add(store, ordering_key="chat")
    second = await add(store, ordering_key="chat")
    job = await claim(store, first)
    assert await settle_one(
        store, job, Settlement(state=JobState.RETRYING, error="busy", retry_after_seconds=60)
    )
    assert await ready_ids(store) == []
    assert await claim_one(store, second) is None
    assert (await store.ready(EVERYTHING)).next_due_at == clock.now + timedelta(seconds=60)
    clock.advance(60)
    assert await ready_ids(store) == [first]
    retried = await claim(store, first)
    assert (retried.attempts, retried.generation) == (2, 2)
    assert await settle_one(store, retried, Settlement(state=JobState.FAILED, error="still busy"))
    assert await ready_ids(store) == [second]


async def test_failure_with_the_largest_number_of_attempts_can_be_retried(store: JobStore) -> None:
    job_id = await add(store, max_attempts=MAX_COUNT)
    broken = Settlement(state=JobState.FAILED, error="broken")
    assert await settle_one(store, await claim(store, job_id), broken)
    await store.retry(job_id, tenant="acme", generation=1, action=OperatorAction(actor="orla"))
    assert (await claim(store, job_id)).attempts == 2


@pytest.mark.parametrize("by_tenant", [True, False])
async def test_retry_is_found_behind_a_long_conversation(
    store: JobStore, clock: ManualClock, by_tenant: bool
) -> None:
    """However many messages wait before it in the line, only the retried one may start."""
    unrelated = await add(store, priority=-10)
    first = await add(store, ordering_key="chat")
    for _ in range(70):
        await add(store, ordering_key="chat", priority=5)
    failure = Settlement(state=JobState.RETRYING, error="busy", retry_after_seconds=60)
    assert await settle_one(store, await claim(store, first), failure)
    clock.advance(60)
    assert await ready_ids(store, replace(EVERYTHING, by_tenant=by_tenant)) == [unrelated, first]


async def test_unresolved_outcome_blocks_its_conversation(store: JobStore) -> None:
    first = await add(store, ordering_key="chat")
    await add(store, ordering_key="chat")
    assert await settle_one(store, await claim(store, first), Settlement(state=JobState.UNCERTAIN))
    assert await ready_ids(store) == []


async def test_future_job_does_not_block_its_conversation(
    store: JobStore, clock: ManualClock
) -> None:
    """A reminder for next week must not hold back today's replies."""
    reminder = await add(store, ordering_key="chat", due_at=clock.now + timedelta(days=7))
    reply = await add(store, ordering_key="chat")
    assert await ready_ids(store) == [reply]
    job = await claim(store, reply)
    clock.advance(timedelta(days=7).total_seconds())
    assert await claim_one(store, reminder) is None
    assert await store.renew([job], lease_seconds=LEASE) == {}


async def test_delayed_job_cannot_start_early(store: JobStore, clock: ManualClock) -> None:
    job_id = await add(store, due_at=clock.now + timedelta(seconds=10))
    clock.advance(9.999)
    assert await ready_ids(store) == []
    assert await claim_one(store, job_id) is None
    clock.advance(0.001)
    assert await ready_ids(store) == [job_id]


async def test_stale_worker_cannot_touch_the_current_attempt(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    job_id = await add(store, ordering_key="chat")
    stale = await claim(store, job_id, owner="worker-1")
    clock.advance(LEASE)
    assert await store.reclaim(limit=10) == [job_id]
    # A replacement process may well reuse the old worker's name.
    current = await claim(other_store, job_id, owner="worker-1")
    assert not await settle_one(store, stale, DONE)
    assert not await settle_one(store, stale, Settlement(state=JobState.WAITING))
    assert await store.renew([stale], lease_seconds=LEASE) == {}
    assert await state(store, job_id) is JobState.RUNNING
    assert await settle_one(other_store, current, DONE)
    assert await state(store, job_id) is JobState.SUCCEEDED


async def test_progress_belongs_to_the_attempt_that_reported_it(
    store: JobStore, clock: ManualClock
) -> None:
    ids = [await add(store) for _ in range(2)]

    async def stored() -> list[Progress | None]:
        jobs = [await store.get(job_id, tenant="acme") for job_id in ids]
        return [job.progress for job in jobs if job is not None]

    first, other = [await claim(store, job_id) for job_id in ids]
    page = Progress(percent=40, text="Reading page 4: “Übersicht”")
    await store.save_progress([(first, page), (other, Progress(text="Waiting"))])
    assert await stored() == [page, Progress(text="Waiting")]

    clock.advance(LEASE + 1)
    await store.reclaim(limit=10)
    second = await claim(store, ids[0], owner="another worker")
    await store.save_progress([(first, Progress(percent=90))])
    assert (await stored())[0] is None, "A lost attempt still wrote its progress."

    last = Progress(percent=100)
    assert await settle_one(store, second, Settlement(state=JobState.SUCCEEDED, progress=last))
    await store.save_progress([(second, Progress(percent=50))])
    assert (await stored())[0] == last


async def test_expired_lease_cannot_settle_before_anyone_reclaims_it(
    store: JobStore, clock: ManualClock
) -> None:
    job = await claim(store, await add(store))
    clock.advance(LEASE)
    assert not await settle_one(store, job, DONE)


async def test_renewed_lease_survives_reclaiming(store: JobStore, clock: ManualClock) -> None:
    job = await claim(store, await add(store))
    clock.advance(LEASE - 1)
    renewed = await store.renew([job], lease_seconds=LEASE)
    clock.advance(LEASE - 1)
    assert await store.reclaim(limit=10) == []
    assert await settle_one(store, renewed[job.id], DONE)


async def test_lost_worker_shows_wherever_its_job_is_read(
    store: JobStore, clock: ManualClock
) -> None:
    lost, follower = [await add(store, ordering_key="chat") for _ in range(2)]
    lease = (await claim(store, lost)).lease
    clock.advance(LEASE / 2)
    healthy = await add(store)
    await claim(store, healthy)

    async def seen() -> list[Any]:
        waiting, one = [await store.get(job_id, tenant="acme") for job_id in (follower, lost)]
        assert waiting is not None
        query = JobQuery(tenant="acme")
        listed, page = await store.jobs(query), (await store.page(PageQuery(jobs=query))).jobs
        for jobs in (listed, page):
            assert [job.worker_lost_at for job in jobs if job.id != lost] == [None, None]
        found = [one, await store.blocker(waiting), *listed, *page]
        return [job.worker_lost_at for job in found if job is not None and job.id == lost]

    assert await seen() == [None] * 4
    clock.advance(LEASE / 2)
    assert lease is not None
    assert await seen() == [lease.expires_at] * 4
    await store.reclaim(limit=10)
    await claim(store, lost)
    assert await seen() == [None] * 4


@pytest.mark.parametrize("asked_before", [False, True])
@pytest.mark.parametrize(
    ("in_a_step", "ends_as"), [(False, JobState.CANCELLED), (True, JobState.UNCERTAIN)]
)
async def test_job_of_a_lost_worker_is_cancelled_at_once(
    store: JobStore, clock: ManualClock, *, asked_before: bool, in_a_step: bool, ends_as: JobState
) -> None:
    """Without a worker nobody hears a request to stop, and a step may have had its effect."""
    first, second = [await add(store, ordering_key="chat") for _ in range(2)]
    lost = await claim(store, first)
    if in_a_step:
        await store.start_step(lost, "charge")
    action = OperatorAction(actor="orla")
    if asked_before:
        asked = await store.cancel(first, tenant="acme", action=action)
        assert asked.state is JobState.RUNNING
    clock.advance(LEASE)
    cancelled = await store.cancel(first, tenant="acme", action=action)
    assert (cancelled.state, cancelled.lease) == (ends_as, None)
    history = await store.history(first, tenant="acme")
    assert [(entry.event, entry.actor) for entry in history][-2:] == [
        (JobEvent.CANCEL_REQUESTED, "orla"),
        (JobEvent.LEASE_LOST, "worker"),
    ]
    assert not await settle_one(store, lost, DONE)
    assert await ready_ids(store) == ([] if in_a_step else [second])


async def test_job_that_keeps_losing_its_worker_ends_as_failed(
    store: JobStore, clock: ManualClock
) -> None:
    job_id = await add(store, max_attempts=2)
    for _ in range(2):
        await claim(store, job_id)
        clock.advance(LEASE)
        await store.reclaim(limit=10)
    assert await state(store, job_id) is JobState.FAILED


async def test_reclaimed_job_is_reported_even_when_the_next_one_fails(
    store: JobStore, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Once a job is stored as failed nobody finds it again, so its report cannot wait."""
    first, second = [await add(store, max_attempts=1) for _ in range(2)]
    for job_id in (first, second):
        await claim(store, job_id)
        clock.advance(1)
    clock.advance(LEASE)
    reports: list[tuple[str, JobState]] = []

    def report(job: Job, state: JobState) -> None:
        reports.append((job.id, state))

    end_attempts = SqlStore._end_attempts

    async def fail_at_second(self: SqlStore, session: Any, endings: Any, now: int) -> None:
        if endings[0][0].id == second:
            raise StoreError("The database went away.")
        await end_attempts(self, session, endings, now)

    with monkeypatch.context() as outage:
        outage.setattr(SqlStore, "_end_attempts", fail_at_second)
        with pytest.raises(StoreError):
            await store.reclaim(limit=10, report=report)
    assert reports == [(first, JobState.FAILED)]
    await store.reclaim(limit=10, report=report)
    assert reports == [(first, JobState.FAILED), (second, JobState.FAILED)]


@pytest.mark.engine("postgres", "mysql", "sqlserver")
async def test_lost_job_in_a_transaction_that_hangs_holds_up_no_other_work(
    store: JobStore, database: Database, clock: ManualClock
) -> None:
    """A worker may freeze while it renews its leases. SQLite has one writer at a time."""
    held, free = [await add(store) for _ in range(2)]
    for job_id in (held, free):
        await claim(store, job_id)
    clock.advance(LEASE)
    frozen = await database.begin()
    try:
        renewal = ("UPDATE fairlane_jobs SET revision = revision + 1 WHERE id = '", held, "'")
        await frozen.run("".join(renewal))
        assert await store.reclaim(limit=10) == [free]
        await frozen.rollback()
    finally:
        await frozen.close()
    assert await store.reclaim(limit=10) == [held]


@pytest.mark.engine("postgres", "mysql", "sqlserver")
@pytest.mark.parametrize(
    "rules", [None, {"acme": TenantRule(jobs=5), "globex": TenantRule(jobs=5)}]
)
async def test_tenant_of_a_claim_that_hangs_holds_up_no_other_tenant(
    client: Client, database: Database, rules: dict[str | None, TenantRule] | None
) -> None:
    """A worker may lose its network in the middle of a claim. SQLite has one writer at a time."""
    jobs = [await add(client.store, tenant=tenant) for tenant in ("acme", "globex")]
    settings = replace(client.settings, database_wait_seconds=1)
    async with Client.connect(database.url, settings=settings) as impatient:
        frozen = await database.begin()
        try:
            await frozen.run(
                "UPDATE fairlane_tenants SET last_started_at = 1 WHERE tenant = 'acme'"
            )
            with pytest.raises(StoreBusyError):
                await claim_all(impatient.store, jobs, rules=rules)
            assert list(await claim_all(impatient.store, jobs, rules=rules)) == [jobs[1]]
            await frozen.rollback()
        finally:
            await frozen.close()
        assert list(await claim_all(impatient.store, jobs, rules=rules)) == [jobs[0]]


async def claim_all(store: JobStore, job_ids: list[str], **options: Any) -> Mapping[str, Job]:
    return await store.claim(job_ids, owner="worker", lease_seconds=LEASE, **options)


async def test_tenant_limit_holds_across_workers(store: JobStore, other_store: JobStore) -> None:
    jobs = [await add(store) for _ in range(6)]
    claims = await asyncio.gather(
        *(
            claim_one(contender, job_id, rules={"acme": TenantRule(jobs=2)})
            for job_id, contender in zip(jobs, [store, other_store] * 3, strict=True)
        )
    )
    assert sum(job is not None for job in claims) == 2


async def test_ended_work_of_the_claiming_worker_leaves_room_under_the_limit(
    store: JobStore, other_store: JobStore
) -> None:
    first, second, third = [await add(store) for _ in range(3)]
    limit: dict[str, Any] = {"lease_seconds": LEASE, "rules": {"acme": TenantRule(jobs=1)}}
    await claim(store, first)
    assert await store.claim([second], owner="worker", **limit) == {}
    # Only the worker that runs a job can say that its work has ended.
    assert await other_store.claim([second], owner="other", ended=[first], **limit) == {}
    assert set(await store.claim([second], owner="worker", ended=[first], **limit)) == {second}
    assert await store.claim([third], owner="worker", ended=[first], **limit) == {}


async def test_flood_does_not_hide_small_tenants_or_old_jobs(store: JobStore) -> None:
    old = await add(store, tenant="flood", priority=-5)
    for _ in range(30):
        await add(store, tenant="flood", priority=50)
    small = await add(store, tenant="small")
    view = await store.ready(EVERYTHING)
    assert {old, small} <= {candidate.job_id for candidate in view.candidates}
    assert len(view.candidates) < 15
    started = await claim(store, small)
    view = await store.ready(EVERYTHING)
    assert view.running == {("small", Lane.STANDARD): Resources(tasks=1)}
    assert started.started_at == view.now


@pytest.mark.parametrize("by_tenant", [True, False])
async def test_jobs_this_worker_cannot_run_do_not_fill_the_view(
    store: JobStore, by_tenant: bool
) -> None:
    for _ in range(10):
        await add(store, payload_version=2, priority=100)
        await add(store, kind="unknown", priority=100)
        await add(store, lane=Lane.HEAVY, priority=100)
    runnable = await add(store)
    work = WorkFilter(lanes=[Lane.STANDARD], kinds=[[("reply", 1)]], by_tenant=by_tenant)
    assert await ready_ids(store, work) == [runnable]


@pytest.mark.parametrize("by_tenant", [True, False])
async def test_worker_finds_only_the_kinds_and_versions_it_handles(
    store: JobStore, by_tenant: bool
) -> None:
    handled = [(f"kind-{number}", 1 + number % 2) for number in range(88)]
    other_version = await add(store, kind="kind-0", payload_version=2)
    other_kind = await add(store, kind="kind-88")
    first, second = [await add(store, kind=k, payload_version=v) for k, v in handled[:2]]
    last = await add(store, kind="kind-87", payload_version=2)
    work = WorkFilter(lanes=[Lane.STANDARD], kinds=[handled], by_tenant=by_tenant)
    assert await ready_ids(store, work) == [first, second, last]
    others = replace(work, kinds=[[("kind-0", 2), ("kind-88", 1)]])
    assert await ready_ids(store, others) == [other_version, other_kind]


async def test_running_job_cannot_settle_into_an_impossible_state(store: JobStore) -> None:
    job = await claim(store, await add(store))
    with pytest.raises(InvalidTransitionError):
        await settle_one(store, job, Settlement(state=JobState.SCHEDULED))


@pytest.mark.parametrize("by_tenant", [True, False])
async def test_long_and_blocked_conversations_hide_nothing(
    store: JobStore, by_tenant: bool
) -> None:
    """Pages full of blocked messages must not end the search."""
    for _ in range(3):
        await add(store, ordering_key="urgent", priority=90)
    busy = await add(store, ordering_key="busy", priority=90)
    await claim(store, busy)
    long = await add(store, ordering_key="long", priority=-10)
    for _ in range(70):
        await add(store, ordering_key="long", priority=80)
    elsewhere = await add(store, ordering_key="split", lane=Lane.HEAVY)
    for _ in range(40):
        await add(store, ordering_key="split", priority=70)
        await add(store, ordering_key="busy", priority=70)
    last = await add(store, ordering_key="last", priority=-50)
    plain = await add(store, priority=-60)
    work = WorkFilter(lanes=[Lane.STANDARD], kinds=[[("reply", 1)]], by_tenant=by_tenant)
    found = await ready_ids(store, work)
    # "long" is represented by its first message although seventy later ones are more urgent.
    assert {long, last, plain} <= set(found)
    assert len(found) == 4
    assert elsewhere not in found
    assert elsewhere in await ready_ids(store)


@pytest.mark.parametrize("work", [EVERYTHING, IN_TURNS])
async def test_very_many_conversations_in_progress_hide_nothing(
    store: JobStore, database: Database, work: WorkFilter
) -> None:
    keys = [{"ordering_key": f"chat-{number}"} for number in range(1200)]
    busy = await add_many(store, database, keys)
    for start in range(0, len(busy), 100):
        await store.claim(busy[start : start + 100], owner="w", lease_seconds=LEASE)
    await add_many(store, database, keys)
    first = await add(store, ordering_key="new", priority=-10)
    await add(store, ordering_key="new")
    plain = await add(store)
    assert await ready_ids(store, work) == [first, plain]


async def test_one_job_that_cannot_start_does_not_keep_its_group_waiting(
    store: JobStore, other_store: JobStore
) -> None:
    running = await add(store)
    await claim(other_store, running)
    first, second = [await add(store, ordering_key="chat") for _ in range(2)]
    plain, other = await add(store, priority=5), await add(store, tenant="globex")
    chosen = [second, "unknown", running, plain, first, other]
    started = await store.claim(chosen, owner="w", lease_seconds=LEASE)
    assert set(started) == {first, plain, other}
    for job_id, job in started.items():
        assert job == await store.get(job_id, tenant=job.submission.tenant)
        assert (job.state, job.attempts, job.generation) == (JobState.RUNNING, 1, 1)
    assert await store.claim(chosen, owner="w", lease_seconds=LEASE) == {}


async def test_group_fills_each_tenants_limit_in_the_order_of_the_choice(store: JobStore) -> None:
    acme = [await add(store) for _ in range(4)]
    globex = [await add(store, tenant="globex") for _ in range(2)]
    heavy = [await add(store, lane=Lane.HEAVY) for _ in range(3)]
    await claim(store, acme[0])
    chosen = [acme[3], globex[0], *heavy, acme[1], acme[2], globex[1]]
    by_lane = TenantRule(lanes={Lane.STANDARD: 2, Lane.INTERACTIVE: 1})
    rules: dict[str | None, TenantRule] = {"acme": by_lane, "globex": by_lane}
    started = await store.claim(chosen, owner="w", lease_seconds=LEASE, rules=rules)
    assert set(started) == {acme[3], *globex, *heavy}


async def test_settling_no_attempts_returns_nothing(store: JobStore) -> None:
    assert await store.settle([]) == {}


async def test_lost_job_does_not_keep_its_group_from_being_settled(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    ids = [await add(store) for _ in range(4)]
    lost = await claim(store, ids[0])
    clock.advance(LEASE)
    await store.reclaim(limit=10)
    current = await claim(other_store, ids[0])
    done, failed, retried = [await claim(store, job_id) for job_id in ids[1:]]
    await store.cancel(retried.id, tenant="acme", action=OperatorAction(actor="orla"))
    long_result = f'"{"ü" * 5000}"'
    endings = [
        (lost, DONE),
        (failed, Settlement(state=JobState.FAILED, error="No such customer.")),
        (done, Settlement(state=JobState.SUCCEEDED, result=long_result)),
        (retried, Settlement(state=JobState.RETRYING, error="busy")),
    ]
    assert set(await store.settle(endings)) == {failed.id, done.id, retried.id}
    assert await state(store, lost.id) is JobState.RUNNING
    outcomes = [await store.get(job.id, tenant="acme") for job in (done, failed, retried)]
    assert [(job.state, job.outcome.result) for job in outcomes if job is not None] == [
        (JobState.SUCCEEDED, long_result),
        (JobState.FAILED, None),
        (JobState.CANCELLED, None),
    ]
    assert [entry.note for entry in await store.history(failed.id, tenant="acme")] == [
        "No such customer."
    ]
    assert await settle_one(other_store, current, DONE)


async def test_group_that_fails_half_way_changes_nothing(
    store: JobStore, database: Database
) -> None:
    """The jobs are written before their history, which is missing here."""
    jobs = [await claim(store, await add(store)) for _ in range(3)]
    transaction = await database.begin()
    await transaction.run("DROP TABLE fairlane_history")
    await transaction.commit()
    await transaction.close()
    with pytest.raises(StoreError):
        await store.settle([(job, DONE) for job in jobs])
    assert [await state(store, job.id) for job in jobs] == [JobState.RUNNING] * 3


async def test_round_looks_at_the_tenants_that_waited_longest(
    store: JobStore, clock: ManualClock
) -> None:
    """More tenants wait than a round can look at. The last to start a job is left for later."""
    for number in range(54):
        await add(store, tenant=f"tenant-{number:02}")
    latest = [await add(store, tenant="latest") for _ in range(2)]
    clock.advance(1)
    await settle_one(store, await claim(store, latest[0]), DONE)
    view = await store.ready(IN_TURNS, room=100)
    chosen = {candidate.job_id for candidate in view.candidates}
    assert (len(chosen), latest[1] in chosen) == (50, False)
    await store.claim(sorted(chosen), owner="w", lease_seconds=LEASE)
    view = await store.ready(IN_TURNS, room=100)
    assert {candidate.tenant for candidate in view.candidates} >= {"latest"}
    assert len(view.candidates) == 5
