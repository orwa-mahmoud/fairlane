"""The application's own function decides which waiting job goes first, on every database."""

import asyncio
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import replace
from typing import Any

import pytest

from fairlane import Client, JobContext, JobRegistry, SchedulingPolicy, WaitingJob, Worker
from fairlane.errors import ConfigurationError
from support.jobs import Message
from support.workers import eventually, running

BY_NUMBER: Mapping[str, Any] = {"jobs_at_once": 1}
BY_RESOURCES: Mapping[str, Any] = {
    "jobs_at_once": None,
    "cpu_millicores": 100,
    "memory_mib": 100,
}


class Diary:
    """Notes which jobs started, and how many ran at once."""

    def __init__(self) -> None:
        self.jobs = JobRegistry()
        self.started: list[str] = []
        self.most_at_once = 0
        self._inside = 0
        self.jobs.job("note", Message, cpu_millicores=100, memory_mib=100)(self._note)

    async def _note(self, context: JobContext, payload: Message) -> None:
        self.started.append(payload.text)
        self._inside += 1
        self.most_at_once = max(self.most_at_once, self._inside)
        await asyncio.sleep(0.01)
        self._inside -= 1

    async def add(self, client: Client, *names: str, key: str | None = None) -> None:
        note = self.jobs.resolve("note", 1)
        for name in names:
            await client.enqueue(note, Message(name), tenant="acme", ordering_key=key)

    async def ran(self, number: int) -> None:
        await eventually(lambda: len(self.started) >= number and not self._inside)


def newest_first(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
    return sorted(waiting, key=lambda job: job.sequence, reverse=True)


@pytest.mark.parametrize("room", [BY_NUMBER, BY_RESOURCES], ids=["number", "resources"])
async def test_newest_job_starts_first(client: Client, room: Mapping[str, Any]) -> None:
    diary = Diary()
    await diary.add(client, "1", "2", "3", "4")
    async with running(client, diary.jobs, pick=newest_first, **room):
        await diary.ran(4)
    assert diary.started == ["4", "3", "2", "1"]


async def test_repeated_unknown_and_missing_jobs_do_no_harm(client: Client) -> None:
    def careless(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
        newest = waiting[-1]
        return [newest, newest, replace(newest, id="unknown"), newest]

    diary = Diary()
    names = [str(number) for number in range(8)]
    await diary.add(client, *names)
    async with running(client, diary.jobs, pick=careless, jobs_at_once=2):
        await diary.ran(8)
    assert sorted(diary.started) == names
    assert set(diary.started[:2]) == {"7", "0"}
    assert diary.most_at_once == 2


def _raises(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
    raise LookupError("no plan for this tenant")


def _forgets_to_return(waiting: Sequence[WaitingJob]) -> Any:
    """Return None."""


@pytest.mark.parametrize(
    ("pick", "error"), [(_raises, LookupError), (_forgets_to_return, TypeError)]
)
async def test_failing_function_is_logged_and_the_usual_order_goes_on(
    client: Client,
    caplog: pytest.LogCaptureFixture,
    pick: Callable[[Sequence[WaitingJob]], Iterable[WaitingJob]],
    error: type[Exception],
) -> None:
    diary = Diary()
    await diary.add(client, "1", "2", "3")
    with caplog.at_level(logging.ERROR, "fairlane.worker"):
        async with running(client, diary.jobs, pick=pick, jobs_at_once=1):
            await diary.ran(3)
    assert diary.started == ["1", "2", "3"]
    (record,) = caplog.records
    assert record.exc_info is not None
    assert record.exc_info[0] is error


async def test_jobs_of_one_key_still_run_one_after_the_other(client: Client) -> None:
    diary = Diary()
    await diary.add(client, "1", "2", "3", key="conversation")
    async with running(client, diary.jobs, pick=newest_first, jobs_at_once=3):
        await diary.ran(3)
    assert diary.started == ["1", "2", "3"]
    assert diary.most_at_once == 1


async def test_large_job_at_the_front_starts_while_small_ones_keep_coming(client: Client) -> None:
    jobs = JobRegistry()
    exported = asyncio.Event()
    small = 0

    @jobs.job("export", Message, cpu_millicores=400, memory_mib=400)
    async def export(context: JobContext, payload: Message) -> None:
        exported.set()

    @jobs.job("note", Message, cpu_millicores=100, memory_mib=100)
    async def note(context: JobContext, payload: Message) -> None:
        nonlocal small
        small += 1
        # Of different length, so that the places never become free together.
        await asyncio.sleep(0.03 + 0.02 * (small % 4))
        if not exported.is_set():
            await client.enqueue(note, Message("next"), tenant="acme")

    def largest_first(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
        return sorted(waiting, key=lambda job: -job.memory_mib)

    for _ in range(12):
        await client.enqueue(note, Message("first"), tenant="acme")
    async with running(
        client,
        jobs,
        pick=largest_first,
        policy=SchedulingPolicy(hold_after_seconds=0.3),
        jobs_at_once=None,
        cpu_millicores=400,
        memory_mib=400,
    ):
        await eventually(lambda: small >= 4)
        await client.enqueue(export, Message("large"), tenant="acme")
        await eventually(exported.is_set)


async def test_async_function_is_refused(client: Client) -> None:
    async def later(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
        return waiting

    pick: Any = later
    with pytest.raises(ConfigurationError, match="plain function"):
        Worker(client, Diary().jobs, pick=pick)
