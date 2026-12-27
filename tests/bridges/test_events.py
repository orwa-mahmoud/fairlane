"""Events are stored with the jobs they are about and lent to one sender, on every database."""

import asyncio
from collections.abc import Sequence
from typing import Any

import pytest

from fairlane import (
    ALL,
    Client,
    EventState,
    JobState,
    Publish,
    Resolution,
    Retention,
    StoredEvent,
)
from fairlane.application.bridges.send import MOST_TRIES, Sender
from fairlane.application.bridges.stopping import Stopping
from fairlane.domain.bridges.brokers import OutgoingEvent, SendReport
from fairlane.domain.jobs.entities import Job, JobSubmission
from fairlane.domain.jobs.ports import JobStore, OperatorAction, Settlement, WorkFilter
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database
from support.workers import until

DAY = 86_400
ORLA = OperatorAction(actor="orla")


async def start(store: JobStore, **options: Any) -> Job:
    values: dict[str, Any] = {"tenant": "acme", "kind": "export", "payload": "{}"}
    submission = JobSubmission(**(values | {"publish": Publish.OUTCOME} | options))
    submitted = await store.enqueue(submission)
    job = await claim_one(store, submitted.job_id)
    assert job is not None
    return job


async def end(store: JobStore, state: JobState = JobState.SUCCEEDED, **options: Any) -> Job:
    job = await start(store, **options)
    assert await settle_one(store, job, Settlement(state=state, result='"private"'))
    return job


async def waiting(store: JobStore) -> Sequence[StoredEvent]:
    found = await store.events(tenant=ALL, state=EventState.WAITING, before=None, limit=50)
    return list(reversed(found))


async def test_every_end_of_a_job_is_told_once_and_nothing_before_it(
    store: JobStore, clock: ManualClock
) -> None:
    job = await start(store)
    assert await settle_one(store, job, Settlement(state=JobState.RETRYING, retry_after_seconds=0))
    assert not await waiting(store)
    clock.advance(1)
    # A worker that looks for work makes the retry that is due wait again.
    await store.ready(WorkFilter(lanes=["standard"], kinds=[[("export", 1)]]))
    again = await claim_one(store, job.id)
    assert again is not None
    assert await settle_one(store, again, Settlement(state=JobState.FAILED, error_code="broken"))
    assert not await settle_one(store, again, Settlement(state=JobState.FAILED))

    unsure = await end(store, JobState.UNCERTAIN)
    assert len(await waiting(store)) == 1  # Nobody knows yet what happened to it.
    found = await store.get(unsure.id, tenant="acme")
    assert found is not None
    await store.resolve(
        found.id,
        tenant="acme",
        generation=found.generation,
        resolution=Resolution.SUCCEEDED,
        action=ORLA,
    )

    stopped = await store.enqueue(
        JobSubmission(tenant="acme", kind="export", payload="{}", publish=Publish.OUTCOME)
    )
    await store.cancel(stopped.job_id, tenant="acme", action=ORLA)

    told = await waiting(store)
    assert [(event.job_id, event.name) for event in told] == [
        (job.id, "export.failed"),
        (unsure.id, "export.succeeded"),
        (stopped.job_id, "export.cancelled"),
    ]
    assert told[0].data["error_code"] == "broken"
    assert "result" not in told[1].data  # It was not asked for, so it does not leave the database.


class _ProcessEndedError(Exception):
    """Stands for a process that is gone before it could commit."""


async def test_event_exists_only_if_the_end_of_its_job_was_committed(
    client: Client, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = await start(client.store)
    store: Any = client.store
    told = store._tell_ended

    async def process_ends(*arguments: Any) -> None:
        await told(*arguments)
        raise _ProcessEndedError

    with monkeypatch.context() as broken:
        broken.setattr(store, "_tell_ended", process_ends)
        with pytest.raises(_ProcessEndedError):
            await settle_one(client.store, job, Settlement(state=JobState.SUCCEEDED))
    found = await client.get(job.id, tenant="acme")
    assert found is not None
    assert found.state is JobState.RUNNING
    assert not await waiting(client.store)
    assert await settle_one(client.store, job, Settlement(state=JobState.SUCCEEDED))
    assert len(await waiting(client.store)) == 1


async def test_two_senders_never_hold_the_same_event_or_one_behind_it(
    store: JobStore, other_store: JobStore, clock: ManualClock
) -> None:
    first = await end(store, ordering_key="account")
    second = await end(store, ordering_key="account")
    other = await end(store, ordering_key="account", tenant="globex")
    mine = await store.claim_events(limit=10, seconds=60)
    assert [event.job_id for event in mine.events] == [first.id, other.id]
    assert not (await other_store.claim_events(limit=10, seconds=60)).events

    # Its process ended. Another one sends the events, and a late answer changes nothing.
    clock.advance(61)
    theirs = await other_store.claim_events(limit=10, seconds=60)
    assert [event.id for event in theirs.events] == [event.id for event in mine.events]
    late = {event.id: "The broker is full." for event in mine.events}
    await store.settle_events(mine, sent=(), set_aside=late, again_in={})
    await other_store.settle_events(
        theirs, sent=[event.id for event in theirs.events], set_aside={}, again_in={}
    )
    assert [event.job_id for event in await waiting(store)] == [second.id]
    next_ones = await store.claim_events(limit=10, seconds=60)
    assert [event.job_id for event in next_ones.events] == [second.id]


class _NeverConfirms:
    """A broker that takes events and says nothing about them."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    async def publish(self, events: Sequence[OutgoingEvent]) -> SendReport:
        self.sent += [event.id for event in events]
        return SendReport()

    async def close(self) -> None: ...


async def test_event_that_is_never_confirmed_is_set_aside_until_an_operator_sends_it(
    store: JobStore, clock: ManualClock
) -> None:
    await end(store)
    (event,) = await waiting(store)
    broker, stopping = _NeverConfirms(), Stopping()
    sender = Sender(broker, store, source="billing", poll_seconds=0.01, stopping=stopping)

    async def set_aside() -> bool:
        clock.advance(600)  # Longer than any wait for the next try.
        return not await waiting(store)

    async with asyncio.TaskGroup() as group:
        group.create_task(sender.run())
        await until(set_aside)
        stopping.ask()
    assert broker.sent == [event.id] * MOST_TRIES
    (kept,) = await store.events(tenant="acme", state=EventState.SET_ASIDE, before=None, limit=5)
    assert kept.detail is not None
    assert not await store.send_again(event.id, tenant="globex")
    assert await store.send_again(event.id, tenant="acme")
    assert [again.id for again in await waiting(store)] == [event.id]


async def test_sent_events_and_refused_ones_expire_and_waiting_ones_stay(
    store: JobStore, clock: ManualClock
) -> None:
    for _ in range(3):
        await end(store)
    claimed = await store.claim_events(limit=2, seconds=60)
    sent, refused = claimed.events
    await store.settle_events(claimed, sent=[sent.id], set_aside={refused.id: "No"}, again_in={})
    retention = Retention(
        succeeded_days=None,
        failed_days=None,
        history_days=None,
        key_days=None,
        event_days=1,
        refused_days=3,
    )
    clock.advance(2 * DAY)
    assert (await store.clean_up(retention, tenant=ALL)).events == 1
    clock.advance(2 * DAY)
    cleaned = await store.clean_up(retention, tenant=ALL)
    assert (cleaned.events, cleaned.refused) == (0, 1)
    assert len(await waiting(store)) == 1
