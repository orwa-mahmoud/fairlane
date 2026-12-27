"""What a worker runs at once, by number or by CPU and memory, on every database."""

import asyncio
import logging
from collections import Counter
from collections.abc import Callable
from contextlib import suppress

import pytest

from fairlane import Client, JobContext, JobRegistry, Resources, Worker
from fairlane.errors import ConfigurationError, InvalidTransitionError
from support import compute_jobs
from support.jobs import Message
from support.workers import eventually, finished, own, running, until


class Hall:
    """Jobs that stay until the test lets them go, and which of them are inside."""

    def __init__(self, *lanes: str) -> None:
        self.jobs = JobRegistry()
        self.inside: list[str] = []
        self.leave = asyncio.Event()
        for lane in lanes:
            self.jobs.job(lane, Message, lane=lane, cpu_millicores=100, memory_mib=100)(self._stay)

    async def _stay(self, context: JobContext, payload: Message) -> None:
        self.inside.append(payload.text)
        await self.leave.wait()

    async def add(self, client: Client, kind: str, name: str, *, tenant: str = "acme") -> str:
        job = self.jobs.resolve(kind, 1)
        return (await client.enqueue(job, Message(name), tenant=tenant)).job_id


async def test_number_of_jobs_decides_and_the_first_in_go_first(client: Client) -> None:
    hall = Hall("standard", "heavy")
    names = [f"{number:03}" for number in range(120)]
    for number, name in enumerate(names):
        kind = ("standard", "heavy")[number % 2]
        await hall.add(client, kind, name, tenant=f"tenant-{number % 60}")
    async with running(client, hall.jobs, jobs_at_once=50):
        await eventually(lambda: len(hall.inside) >= 50)
        await asyncio.sleep(0.1)
        assert hall.inside == names[:50]
        hall.leave.set()
        await eventually(lambda: len(hall.inside) == 120)


async def test_cpu_and_memory_decide_without_a_number_of_jobs(client: Client) -> None:
    hall = Hall("standard")
    for number in range(75):
        await hall.add(client, "standard", str(number))
    async with running(
        client, hall.jobs, jobs_at_once=None, cpu_millicores=7000, memory_mib=100_000
    ):
        await eventually(lambda: len(hall.inside) >= 70)
        await asyncio.sleep(0.1)
        assert len(hall.inside) == 70
        hall.leave.set()
        await eventually(lambda: len(hall.inside) == 75)


async def test_own_lanes_keep_room_free_and_stay_below_their_most(client: Client) -> None:
    hall = Hall("standard", "replies", "reports")
    for number in range(30):
        await hall.add(client, "reports", f"report-{number}")
    for number in range(30):
        await hall.add(client, "standard", f"plain-{number}")
    async with running(client, hall.jobs, jobs_at_once=12, lanes="replies:2-12,reports:0-4"):
        await eventually(lambda: len(hall.inside) >= 10)
        await asyncio.sleep(0.1)
        kinds = Counter(name.partition("-")[0] for name in hall.inside)
        assert kinds == {"report": 4, "plain": 6}
        await hall.add(client, "replies", "reply-1")
        await eventually(lambda: "reply-1" in hall.inside)
        hall.leave.set()


async def test_workers_of_one_client_keep_to_their_own_numbers_and_lanes(client: Client) -> None:
    halls = {lane: Hall("standard", "replies", "reports") for lane in ("replies", "reports")}
    for lane, hall in halls.items():
        for number in range(8):
            await hall.add(client, lane, f"{lane}-{number}")
    replies, reports = halls.values()
    async with (
        running(client, replies.jobs, jobs_at_once=5, lanes="replies:5-5,reports"),
        running(client, reports.jobs, jobs_at_once=3, lanes="reports:3-3,replies"),
    ):
        await eventually(lambda: (len(replies.inside), len(reports.inside)) == (5, 3))
        await asyncio.sleep(0.1)
        assert all(name.startswith("replies") for name in replies.inside)
        assert all(name.startswith("reports") for name in reports.inside)
        assert (len(replies.inside), len(reports.inside)) == (5, 3)
        replies.leave.set()
        reports.leave.set()


async def test_plain_job_passes_calculation_jobs_that_wait_for_their_maximum(
    client: Client,
) -> None:
    for _ in range(30):
        last = await client.enqueue(compute_jobs.spin, compute_jobs.Order(300), tenant="acme")
    plain = await client.enqueue(compute_jobs.answer, compute_jobs.Order(1), tenant="acme")
    async with running(client, compute_jobs.jobs, jobs_at_once=10, compute_max=1):
        await finished(client, plain.job_id)
        waiting = await client.get(last.job_id, tenant="acme")
        assert waiting is not None
        assert waiting.attempts == 0
        for job in await client.jobs(tenant="acme"):
            if job.finished_at is None:
                with suppress(InvalidTransitionError):  # It may end before it is cancelled.
                    await client.cancel(job.id, tenant="acme", actor="test")


async def test_job_saved_without_its_handler_runs_as_described(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    shared, done = JobRegistry(), list[str]()
    reply = shared.describe(
        "reply", Message, lane="replies", priority=5, cpu_millicores=700, memory_mib=300
    )
    # A lane that the worker does not have is no concern of a worker without the handler.
    other = shared.describe("other", Message, lane="elsewhere", version=2)
    left = await client.enqueue(other, Message("left"), tenant="acme")
    sent = await client.enqueue(reply, Message("hello"), tenant="acme")

    @shared.handles(reply)
    async def handle(context: JobContext, payload: Message) -> None:
        done.append(payload.text)

    with caplog.at_level(logging.WARNING, "fairlane.worker"):
        async with running(
            client,
            shared,
            lanes="replies",
            jobs_at_once=None,
            cpu_millicores=1000,
            memory_mib=1000,
        ):
            job = await finished(client, sent.job_id)
    waiting = await client.get(left.job_id, tenant="acme")

    assert done == ["hello"]
    submission = job.submission
    assert (submission.lane, submission.priority) == ("replies", 5)
    assert submission.demand == Resources(cpu_millicores=700, memory_mib=300)
    assert waiting is not None
    assert waiting.attempts == 0
    assert len([line for line in caplog.messages if "no handler for other version 2" in line]) == 1


def _silent(jobs: JobRegistry) -> None:
    @jobs.job("silent", Message)
    async def silent(context: JobContext, payload: Message) -> None: ...


def _lost(jobs: JobRegistry) -> None:
    @jobs.job("lost", Message, lane="mails", cpu_millicores=1, memory_mib=1)
    async def lost(context: JobContext, payload: Message) -> None: ...


@pytest.mark.parametrize(
    ("add", "message"), [(_silent, "do not say.*silent"), (_lost, r"lost \(mails\)")]
)
async def test_worker_that_could_not_place_a_job_does_not_start(
    client: Client, add: Callable[[JobRegistry], None], message: str
) -> None:
    jobs = JobRegistry()
    add(jobs)
    settings = own(client, jobs_at_once=None, cpu_millicores=1000, memory_mib=1000)
    with pytest.raises(ConfigurationError, match=message):
        Worker(client, jobs, settings=settings)


async def test_name_of_a_worker_that_a_database_cannot_hold_is_refused(client: Client) -> None:
    worker = Worker(client, JobRegistry(), name="w" * 200)
    working = asyncio.create_task(worker.run())

    async def is_listed() -> bool:
        return bool(await client.workers())

    await until(is_listed)
    worker.stop()
    await working
    with pytest.raises(ConfigurationError, match="201 characters"):
        Worker(client, JobRegistry(), name="w" * 201)


@pytest.mark.parametrize(("most", "told"), [(None, True), (2, False)])
async def test_worker_says_once_how_many_processes_it_may_start(
    client: Client, caplog: pytest.LogCaptureFixture, most: int | None, told: bool
) -> None:
    with caplog.at_level(logging.INFO, "fairlane.worker"):
        async with running(client, compute_jobs.jobs, jobs_at_once=60, compute_max=most):
            pass
    lines = [line for line in caplog.messages if "FAIRLANE_COMPUTE_MAX" in line]
    assert len(lines) == told
    assert all("60 processes" in line for line in lines)


async def test_worker_without_any_handler_says_so(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    async with running(client, JobRegistry()) as worker:
        await eventually(lambda: any(worker.name in message for message in caplog.messages))
    assert any(worker.name in record.getMessage() for record in caplog.records)
