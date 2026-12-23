"""Schedules that an operator changes, adds or runs, on every database."""

import asyncio
from collections.abc import Sequence

import pytest

from fairlane import Client, Job, Settings, StoredSchedule
from fairlane.domain.jobs.ports import JobStore, OperatorAction
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.errors import ConfigurationError, ScheduleConflictError, ScheduleNotFoundError
from support.clock import ManualClock
from support.jobs import Message, reply

HOUR = 3600
OPERATOR = OperatorAction(actor="orla", reason="The disk is full.")


async def start_app(client: Client, *, rule: str = "0 */6 * * *", text: str = "old") -> None:
    """Save the schedule as an application does each time it starts."""
    await client.schedule(reply, Message(text), name="clean files", rule=rule, zone="UTC")


async def rules(client: Client) -> dict[str, str]:
    return {each.schedule.name: each.schedule.recurrence.rule for each in await client.schedules()}


def runs(jobs: Sequence[Job]) -> list[tuple[int, str]]:
    return sorted((job.due_at.hour, job.submission.payload) for job in jobs)


async def test_changed_times_outlive_a_restart_until_they_are_restored(client: Client) -> None:
    await start_app(client)
    changed = await client.change_schedule("clean files", rule="0 */8 * * *", zone="UTC")
    await start_app(client)
    assert await rules(client) == {"clean files": "0 */8 * * *"}
    await start_app(client, rule="0 */4 * * *")
    (stored,) = await client.schedules()
    assert stored.next_run_at == changed.next_run_at
    assert stored.app_recurrence == Recurrence.parse("0 */4 * * *", "UTC")
    restored = await client.restore_schedule("clean files")
    assert (restored.schedule.recurrence.rule, restored.app_recurrence) == ("0 */4 * * *", None)
    await start_app(client, rule="0 */2 * * *")
    assert await rules(client) == {"clean files": "0 */2 * * *"}


async def test_added_times_run_beside_the_others_with_the_newest_input(
    store: JobStore, clock: ManualClock
) -> None:
    client = Client(store, Settings())
    await start_app(client, rule="0 13 * * *")
    await client.add_schedule("second", copy_of="clean files", rule="0 14 * * *", zone="UTC")
    third = await client.add_schedule("third", copy_of="second", rule="0 15 * * *", zone="UTC")
    assert third.copy_of == "clean files"
    await start_app(client, rule="0 13 * * *", text="new")
    assert await rules(client) == {
        "clean files": "0 13 * * *",
        "second": "0 14 * * *",
        "third": "0 15 * * *",
    }
    for _ in range(24):
        clock.advance(HOUR)
        await store.run_schedules(limit=10)
    new = '{"text":"new"}'
    assert runs(await client.jobs()) == [(13, new), (14, new), (15, new)]


async def test_a_job_does_not_get_the_same_times_or_name_twice(client: Client) -> None:
    await start_app(client)
    await client.add_schedule("second", copy_of="clean files", rule="0 9 * * *", zone="UTC")
    with pytest.raises(ScheduleConflictError, match="clean files"):
        await client.add_schedule("again", copy_of="second", rule="0 0,6,12,18 * * *", zone="UTC")
    with pytest.raises(ScheduleConflictError, match="second"):
        await client.change_schedule("clean files", rule="0 9 * * *", zone="UTC")
    with pytest.raises(ScheduleConflictError, match="Choose another name"):
        await client.add_schedule("second", copy_of="clean files", rule="0 7 * * *", zone="UTC")
    with pytest.raises(ConfigurationError):
        await client.change_schedule("clean files", rule="0 25 * * *", zone="UTC")
    assert await rules(client) == {"clean files": "0 */6 * * *", "second": "0 9 * * *"}


async def test_schedule_runs_once_by_hand_and_the_history_says_who(
    client: Client, store: JobStore
) -> None:
    await start_app(client)
    before = await client.pause_schedule("clean files")
    submitted = await store.run_schedule("clean files", tenant=None, action=OPERATOR)
    (job,) = await client.jobs()
    assert (job.id, job.submission.payload) == (submitted.job_id, '{"text":"old"}')
    (entry,) = await client.history(job.id)
    assert (entry.event, entry.actor, entry.note) == ("run_by_hand", "orla", OPERATOR.reason)
    assert await client.schedules() == [before]


async def test_schedule_of_another_tenant_is_out_of_reach(client: Client) -> None:
    await start_app(client)
    times = {"rule": "0 9 * * *", "zone": "UTC", "tenant": "acme"}
    with pytest.raises(ScheduleNotFoundError):
        await client.change_schedule("clean files", **times)
    with pytest.raises(ScheduleNotFoundError):
        await client.add_schedule("mine", copy_of="clean files", **times)
    with pytest.raises(ScheduleNotFoundError):
        await client.run_schedule("clean files", tenant="acme", actor="orla")
    assert await rules(client) == {"clean files": "0 */6 * * *"}
    assert await client.jobs() == []


async def test_a_change_and_a_restart_at_once_keep_the_change(client: Client) -> None:
    await start_app(client)

    async def change() -> StoredSchedule:
        return await client.change_schedule("clean files", rule="0 */8 * * *", zone="UTC")

    await asyncio.gather(start_app(client), change(), start_app(client))
    assert await rules(client) == {"clean files": "0 */8 * * *"}
