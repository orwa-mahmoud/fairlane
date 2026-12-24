"""The application's own function says when room is collected for a large job."""

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fairlane import Client, JobContext, JobRegistry, SchedulingPolicy, WaitingJob
from fairlane.application.own_hold import OwnHold
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources
from support.jobs import Message
from support.workers import eventually, running

NOW = datetime(2026, 1, 1, tzinfo=UTC)


class Flood:
    """Small jobs that keep coming until the large one has started."""

    def __init__(self, client: Client) -> None:
        self.jobs = JobRegistry()
        self.exported = asyncio.Event()
        self.small = 0
        self._client = client
        self._export = self.jobs.job("export", Message, cpu_millicores=400, memory_mib=400)(
            self._run_export
        )
        self._note = self.jobs.job("note", Message, cpu_millicores=100, memory_mib=100)(
            self._run_note
        )

    async def _run_export(self, context: JobContext, payload: Message) -> None:
        self.exported.set()

    async def _run_note(self, context: JobContext, payload: Message) -> None:
        self.small += 1
        # Of different length, so that the places never become free together.
        await asyncio.sleep(0.03 + 0.02 * (self.small % 4))
        if not self.exported.is_set():
            await self._client.enqueue(self._note, Message("next"), tenant="acme")

    async def add_small(self, number: int) -> None:
        for _ in range(number):
            await self._client.enqueue(self._note, Message("first"), tenant="acme")

    async def add_large(self) -> None:
        await self._client.enqueue(self._export, Message("large"), tenant="acme")


async def test_worker_collects_room_after_the_time_of_the_job(client: Client) -> None:
    seen: list[WaitingJob] = []

    def hold(job: WaitingJob) -> float:
        seen.append(job)
        return 0.3 if job.kind == "export" else 600

    flood = Flood(client)
    await flood.add_small(12)
    async with running(
        client,
        flood.jobs,
        policy=SchedulingPolicy(hold_after_seconds=hold),
        jobs_at_once=None,
        cpu_millicores=400,
        memory_mib=400,
    ):
        await eventually(lambda: flood.small >= 4)
        await flood.add_large()
        await eventually(flood.exported.is_set)
    (large, *_) = [job for job in seen if job.kind == "export"]
    assert (large.tenant, large.lane, large.memory_mib) == ("acme", "standard", 400)


def _raises(job: WaitingJob) -> float:
    raise LookupError("no plan for this tenant")


def _forgets_to_return(job: WaitingJob) -> Any:
    """Return None."""


def _returns_no_time(job: WaitingJob) -> float:
    return -1


@pytest.mark.parametrize(
    ("hold", "error"),
    [(_raises, LookupError), (_forgets_to_return, TypeError), (_returns_no_time, ValueError)],
)
async def test_failing_function_is_logged_and_the_worker_goes_on(
    client: Client,
    caplog: pytest.LogCaptureFixture,
    hold: Callable[[WaitingJob], float],
    error: type[Exception],
) -> None:
    flood = Flood(client)
    await flood.add_large()
    await flood.add_small(8)
    await flood.add_large()
    with caplog.at_level(logging.ERROR, "fairlane.worker"):
        async with running(
            client,
            flood.jobs,
            policy=SchedulingPolicy(hold_after_seconds=hold),
            jobs_at_once=None,
            cpu_millicores=400,
            memory_mib=400,
        ):
            await eventually(lambda: flood.exported.is_set() and flood.small >= 8)
    (record,) = caplog.records
    assert record.exc_info is not None
    assert record.exc_info[0] is error


def test_failing_function_leaves_the_default_and_is_logged_once_a_minute(
    caplog: pytest.LogCaptureFixture,
) -> None:
    hold = OwnHold(SchedulingPolicy(hold_after_seconds=_raises), worker="w")
    job = Candidate(
        job_id="1",
        sequence=1,
        tenant="acme",
        kind="export",
        lane="standard",
        demand=Resources(),
        ready_at=NOW,
    )
    assert [hold(job, NOW + timedelta(seconds=second)) for second in range(120)] == [30.0] * 120
    assert len(caplog.records) == 2
