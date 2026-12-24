"""Cleanup frees space without weakening replay protection, on every database."""

import asyncio
from typing import Any

import pytest

from fairlane import ALL, Cleanup, Retention
from fairlane.domain.jobs.entities import Job, JobState, JobSubmission
from fairlane.domain.jobs.ports import JobStore, OperatorAction, Settlement, Submitted
from fairlane.domain.jobs.retention import LONGEST_DAYS
from fairlane.errors import ConfigurationError
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database

DAY = 86_400
NOTHING = Cleanup()
EVERYTHING = Retention(succeeded_days=0, failed_days=0, history_days=0, key_days=0)
ORLA = OperatorAction(actor="orla")


async def add(store: JobStore, key: str, **options: Any) -> Submitted:
    values = {"tenant": "acme", "kind": "reply", "payload": "{}", "idempotency_key": key}
    return await store.enqueue(JobSubmission(**(values | options)))


async def end(store: JobStore, submitted: Submitted, state: JobState) -> Job:
    job = await claim_one(store, submitted.job_id)
    assert job is not None
    assert await settle_one(store, job, Settlement(state=state))
    return job


async def exists(store: JobStore, submitted: Submitted) -> bool:
    return await store.get(submitted.job_id, tenant="acme") is not None


async def test_each_kind_of_row_has_its_own_age(store: JobStore, clock: ManualClock) -> None:
    done = await add(store, "done")
    await end(store, done, JobState.SUCCEEDED)
    failed = await add(store, "failed")
    await end(store, failed, JobState.FAILED)
    retention = Retention(succeeded_days=1, failed_days=3, history_days=5, key_days=7)
    expected = {
        0: NOTHING,
        2: Cleanup(succeeded=1),
        4: Cleanup(failed=1),
        6: Cleanup(history=2),
        8: Cleanup(keys=2),
    }
    start = clock.now
    for days, cleanup in expected.items():
        clock.now = start
        clock.advance(days * DAY)
        assert await store.preview_cleanup(retention, tenant=ALL) == cleanup
        assert await store.clean_up(retention, tenant=ALL) == cleanup
        if days == 6:
            # The job and its history are gone, and its key still refuses a duplicate.
            replay = await add(store, "done")
            assert (replay.replayed, replay.job_id) == (True, done.job_id)
    assert not (await add(store, "done")).replayed


async def test_largest_age_deletes_nothing_and_a_larger_one_is_refused(store: JobStore) -> None:
    await end(store, await add(store, "done"), JobState.SUCCEEDED)
    days = LONGEST_DAYS
    retention = Retention(succeeded_days=days, failed_days=days, history_days=days, key_days=days)
    assert await store.preview_cleanup(retention, tenant=ALL) == NOTHING
    assert await store.clean_up(retention, tenant=ALL) == NOTHING
    with pytest.raises(ConfigurationError, match=f"succeeded_days.* to {LONGEST_DAYS}"):
        Retention(succeeded_days=LONGEST_DAYS + 1)


async def test_unfinished_and_uncertain_work_is_never_deleted(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    waiting = await add(store, "waiting")
    uncertain = await add(store, "uncertain")
    await end(store, uncertain, JobState.UNCERTAIN)
    clock.advance(1000 * DAY)
    assert await store.clean_up(EVERYTHING, tenant=ALL) == NOTHING
    for key, original in (("waiting", waiting), ("uncertain", uncertain)):
        assert (await add(store, key)).job_id == original.job_id
    assert len(await store.history(uncertain.job_id, tenant="acme")) == 1


async def test_cleanup_stays_inside_one_tenant(store: JobStore, clock: ManualClock) -> None:
    for tenant in ("acme", "globex"):
        job = await add(store, "k", tenant=tenant)
        await end(store, job, JobState.SUCCEEDED)
    clock.advance(DAY)
    assert await store.clean_up(EVERYTHING, tenant="globex") == Cleanup(
        succeeded=1, history=1, keys=1
    )
    assert await store.preview_cleanup(EVERYTHING, tenant="acme") == Cleanup(
        succeeded=1, history=1, keys=1
    )


async def test_cleanup_without_a_tenant_leaves_every_tenant_alone(
    store: JobStore, clock: ManualClock
) -> None:
    for tenant in ("acme", None):
        await end(store, await add(store, "k", tenant=tenant), JobState.SUCCEEDED)
    clock.advance(DAY)
    one_job = Cleanup(succeeded=1, history=1, keys=1)
    assert await store.preview_cleanup(EVERYTHING, tenant=None) == one_job
    assert await store.clean_up(EVERYTHING, tenant=None) == one_job
    assert await store.clean_up(EVERYTHING, tenant=ALL) == one_job


async def test_many_rows_are_deleted_in_several_transactions(
    store: JobStore, clock: ManualClock, database: Database
) -> None:
    for number in range(450):
        job = await add(store, f"k{number}")
        if number % 150 == 0:
            continue
        await end(store, job, JobState.SUCCEEDED)
    clock.advance(DAY)
    cleaned = await store.clean_up(EVERYTHING, tenant=ALL)
    assert (cleaned.succeeded, cleaned.keys) == (447, 447)
    assert await database.rows("SELECT COUNT(*) FROM fairlane_jobs") == [(3,)]


async def test_cleanup_racing_a_retry_and_a_duplicate_keeps_the_protection(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    for round_number in range(15):
        key = f"k{round_number}"
        submitted = await add(store, key, ordering_key="chat")
        failed = await end(store, submitted, JobState.FAILED)
        clock.advance(DAY)
        _, retried, duplicate = await asyncio.gather(
            other_store.clean_up(EVERYTHING, tenant=ALL),
            store.retry(submitted.job_id, tenant="acme", generation=failed.generation, action=ORLA),
            other_store.enqueue(
                JobSubmission(
                    tenant="acme",
                    kind="reply",
                    payload="{}",
                    idempotency_key=key,
                    ordering_key="chat",
                )
            ),
            return_exceptions=True,
        )
        assert isinstance(duplicate, Submitted)
        if isinstance(retried, Job):
            # The retry won, so the job lives on and is still the only one for its key.
            assert await exists(store, submitted)
            assert (duplicate.job_id, duplicate.replayed) == (submitted.job_id, True)
            await end(store, submitted, JobState.SUCCEEDED)
        elif not duplicate.replayed:
            await end(store, duplicate, JobState.SUCCEEDED)


async def test_key_of_a_failed_job_lasts_until_the_job_is_gone(
    store: JobStore, clock: ManualClock
) -> None:
    submitted = await add(store, "k")
    failed = await end(store, submitted, JobState.FAILED)
    clock.advance(10 * DAY)
    short_keys = Retention(failed_days=30, key_days=1)
    assert (await store.clean_up(short_keys, tenant=ALL)).keys == 0
    await store.retry(submitted.job_id, tenant="acme", generation=failed.generation, action=ORLA)
    assert (await add(store, "k")).job_id == submitted.job_id


async def test_key_that_was_cleaned_up_finds_nothing(store: JobStore, clock: ManualClock) -> None:
    kept = await add(store, "k")
    await end(store, kept, JobState.SUCCEEDED)
    clock.advance(2 * DAY)

    async def found() -> str | None:
        job = await store.find("reply", "k", tenant="acme")
        return None if job is None else job.id

    assert await found() == kept.job_id
    assert (await store.clean_up(Retention(key_days=1), tenant=ALL)).keys == 1
    assert await exists(store, kept)
    assert await found() is None

    gone = await add(store, "k")
    await end(store, gone, JobState.SUCCEEDED)
    clock.advance(2 * DAY)
    assert (await store.clean_up(Retention(succeeded_days=1), tenant=ALL)).keys == 0
    assert not await exists(store, gone)
    assert await found() is None
