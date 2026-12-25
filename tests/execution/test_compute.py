"""Compute jobs in real child processes."""

import asyncio
import json
import multiprocessing
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import UUID

import pytest
import pytest_asyncio

from fairlane import (
    Client,
    ComputeContext,
    JobRegistry,
    JobState,
    Profile,
    Progress,
    Settings,
    Worker,
)
from fairlane.domain.events import AttemptEnded, WorkerEvent
from fairlane.domain.jobs.registration import JobKind
from fairlane.errors import ConfigurationError
from fairlane.infrastructure.execution.process_executor import ProcessExecutor
from support import slow_start
from support.compute_jobs import (
    Order,
    Page,
    answer,
    ask_with_its_payload,
    copy,
    count,
    crash,
    customer_of,
    double,
    doubled,
    hang,
    hang_beside_a_copy,
    hoard,
    identify,
    inspect,
    jobs,
    keyed,
    leave,
    leave_a_thread,
    misread,
    outlast_stop,
    panic,
    read_side_by_side,
    record_and_finish,
    refuse,
    refuse_at_length,
    refuse_in_write,
    spin,
    total,
    work_beside_a_thread,
)
from support.databases import SqliteDatabase
from support.processes import is_alive, worker_process
from support.workers import eventually, finished, own, running

pytestmark = pytest.mark.engine("sqlite")

STARTS_ITSELF = """
import asyncio
import sys
from dataclasses import dataclass

from fairlane import Client, ComputeContext, JobRegistry, Profile, Worker

jobs = JobRegistry()


@dataclass
class Page:
    number: int


@jobs.job("draw", Page, profile=Profile.COMPUTE, max_attempts=1)
def draw(context: ComputeContext, page: Page) -> int:
    return page.number


async def main() -> None:
    async with Client.connect(sys.argv[1]) as client:
        key = sys.argv[2] or None
        job = await client.enqueue(draw, Page(1), idempotency_key=key)
        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())
        await client.wait(job.job_id, timeout_seconds=20)
        worker.stop()
        await running


asyncio.run(main())
"""
"""A program without the line ``if __name__ == "__main__":``."""


@pytest_asyncio.fixture
async def client(database: SqliteDatabase) -> AsyncIterator[Client]:
    settings = Settings(poll_seconds=0.05, lease_seconds=1)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


@pytest.fixture(autouse=True)
def no_child_is_left_behind() -> object:
    yield
    assert multiprocessing.active_children() == []


async def test_child_inherits_nothing_and_is_reused(
    client: Client, database: SqliteDatabase
) -> None:
    async with running(client, jobs, compute_max=1):
        places = []
        for number in range(2):
            submitted = await client.enqueue(inspect, Order(number), tenant="acme")
            job = await finished(client, submitted.job_id)
            places.append(inspect.results.decode(job.outcome.result or ""))
    assert places[0].pid == places[1].pid != os.getpid()
    assert database.path.stat().st_ino not in places[0].open_files
    assert not places[0].has_event_loop


async def test_child_reads_through_the_worker(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(total, Order(7), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (
        total.results.decode(job.outcome.result or "") == "9.99 at 2026-01-01 00:00:00+00:00 for 7"
    )


async def test_child_sees_the_key_its_job_was_submitted_with(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        for key, result in (("order-1", '"order-1"'), (None, "null")):
            submitted = await client.enqueue(keyed, Order(1), tenant="acme", idempotency_key=key)
            job = await finished(client, submitted.job_id)
            assert job.outcome.result == result


async def test_child_runs_the_handler_of_a_described_kind(client: Client) -> None:
    submitted = await client.enqueue(doubled, Order(21), tenant="acme")
    async with running(client, jobs):
        job = await finished(client, submitted.job_id)
    assert double.results.decode(job.outcome.result or "") == 42


async def test_ids_of_a_database_driver_pass_between_child_and_worker(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(customer_of, Order(7), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert customer_of.results.decode(job.outcome.result or "") == UUID(int=8)


async def test_child_reports_progress_between_its_other_messages(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(count, Order(500), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.outcome.result, job.progress) == ('"9.99"', Progress(percent=100))


async def test_threads_of_a_child_get_their_own_answers(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(read_side_by_side, Order(100), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.outcome.result) == (JobState.SUCCEEDED, "true")


async def test_thread_that_outlives_its_job_reaches_no_other(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        first = await client.enqueue(leave_a_thread, Order(1), tenant="acme")
        process = json.loads((await finished(client, first.job_id)).outcome.result or "")
        second = await client.enqueue(work_beside_a_thread, Order(5), tenant="globex")
        job = await finished(client, second.job_id, tenant="globex")
    assert job.progress is None
    assert json.loads(job.outcome.result or "") == [process, True, 5]


async def test_event_loop_stays_responsive_during_cpu_work(client: Client) -> None:
    """The job outlasts its lease, so it succeeds only if renewals kept running."""
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(spin, Order(1500), tenant="acme")
        longest_pause = 0.0
        job = None
        while job is None or job.state is not JobState.SUCCEEDED:
            before = time.monotonic()
            await asyncio.sleep(0.01)
            longest_pause = max(longest_pause, time.monotonic() - before)
            job = await client.get(submitted.job_id, tenant="acme")
    assert job.attempts == 1
    assert longest_pause < 0.5


async def test_job_that_exits_is_not_taken_for_a_crash(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(leave, Order(2), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.outcome.error) == (JobState.FAILED, "SystemExit")
    assert "sys.exit(order.number)" in caplog.text


async def test_crashed_child_is_replaced_and_the_job_retried(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(crash, Order(1), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 2)
    lost = (await client.history(job.id, tenant="acme"))[0]
    assert lost.note is not None
    assert "ended unexpectedly" in lost.note


async def test_error_that_is_no_exception_is_reported_by_its_name(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(panic, Order(1), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.outcome.error) == (JobState.FAILED, "PanicError")
    assert "index out of bounds" in caplog.text


async def test_child_that_died_while_idle_costs_no_attempt(client: Client) -> None:
    """A system that runs out of memory may end any process."""
    async with running(client, jobs, compute_max=1):
        first = await client.enqueue(spin, Order(1), tenant="acme")
        await finished(client, first.job_id)
        (idle,) = multiprocessing.active_children()
        idle.kill()
        await eventually(lambda: not idle.is_alive())
        second = await client.enqueue(spin, Order(1), tenant="acme")
        job = await finished(client, second.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 1)


@pytest.mark.parametrize("letter", ["\N{ARABIC LETTER MEEM}", "\N{GRINNING FACE}", '"', "\x7f"])
async def test_child_takes_and_returns_the_largest_payload(client: Client, letter: str) -> None:
    room = client.settings.max_payload_bytes - len('{"text":""}')
    page = Page(letter * (room // len(json.dumps(letter, ensure_ascii=False)[1:-1].encode())))
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(copy, page, tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.outcome.error is None
    assert copy.results.decode(job.outcome.result or "") == page


@pytest.mark.parametrize("kind", [refuse, refuse_in_write], ids=["handler", "operation"])
async def test_child_errors_keep_their_meaning(
    client: Client, caplog: pytest.LogCaptureFixture, kind: JobKind[Order]
) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(kind, Order(3), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.FAILED, 1)
    assert job.outcome.error == "JobFailedError: page 3 is damaged"
    assert job.outcome.error_code == "PAGE_DAMAGED"
    assert "compute_jobs.py" in caplog.text


async def test_child_that_gives_a_very_long_reason_is_not_tried_again(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(refuse_at_length, Order(100_000), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts, job.outcome.error_code) == (
        JobState.FAILED,
        1,
        "JobFailedError",
    )
    assert (job.outcome.error or "").startswith("JobFailedError: \N{GRINNING FACE}")


async def test_value_that_cannot_leave_the_child_is_refused_with_what_can(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(ask_with_its_payload, Order(1), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.FAILED, 1)
    assert "'Order' cannot pass" in caplog.text


async def test_uncertain_operation_of_a_child_waits_for_an_operator(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(refuse_in_write, Order(0), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.UNCERTAIN, 1)


async def test_long_message_of_an_error_in_a_child_is_kept(client: Client) -> None:
    async with running(client, jobs, compute_max=1, keep_error_messages=True):
        submitted = await client.enqueue(misread, Order(100_000), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.outcome.error == "ValueError"
    (failed,) = await client.history(job.id, tenant="acme")
    assert failed.message == "\N{GRINNING FACE}" * 999 + "…"


@pytest.mark.skipif(sys.platform == "win32", reason="Windows sends no SIGTERM")
async def test_stop_signal_to_every_process_leaves_the_job_running(client: Client) -> None:
    """A service manager signals the whole group. What the job itself started can still be ended."""
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(outlast_stop, Order(60), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert json.loads(job.outcome.result or "") == [-signal.SIGTERM, -signal.SIGTERM]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot hold signals back")
@pytest.mark.parametrize("stop", [signal.SIGINT, signal.SIGTERM])
async def test_stop_signal_to_a_process_that_starts_costs_no_attempt(
    client: Client, stop: signal.Signals
) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(spin, Order(1), tenant="acme")
        await eventually(lambda: len(multiprocessing.active_children()) == 1)
        os.kill(multiprocessing.active_children()[0].pid or 0, stop)
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 1)


async def test_hung_child_is_killed_and_its_slot_freed(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        stuck = await client.enqueue(hang, Order(1), tenant="acme")
        job = await finished(client, stuck.job_id)
        assert job.state is JobState.FAILED
        following = await client.enqueue(total, Order(2), tenant="acme")
        assert (await finished(client, following.job_id)).state is JobState.SUCCEEDED


async def test_time_limit_leaves_out_the_start_of_the_child(client: Client) -> None:
    async with running(client, slow_start.jobs, compute_max=1):
        submitted = await client.enqueue(slow_start.quick, Order(7), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.outcome.result) == (JobState.SUCCEEDED, "7")


@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot fork")
async def test_killed_child_whose_own_process_lives_on_holds_nothing(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        for _ in range(2):
            stuck = await client.enqueue(hang_beside_a_copy, Order(12), tenant="acme")
            assert (await finished(client, stuck.job_id)).state is JobState.FAILED
        following = await client.enqueue(total, Order(2), tenant="acme")
        assert (await finished(client, following.job_id)).state is JobState.SUCCEEDED


async def test_cancelling_compute_work_kills_its_process(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(spin, Order(60_000), tenant="acme")
        await eventually(lambda: len(multiprocessing.active_children()) == 1)
        child = multiprocessing.active_children()[0]
        await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        job = await finished(client, submitted.job_id)
        assert job.state is JobState.CANCELLED
        assert child not in multiprocessing.active_children()


async def test_child_that_is_cancelled_while_it_is_created_is_gone(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    start = ProcessExecutor._start
    created = threading.Event()

    def start_slowly(executor: ProcessExecutor) -> object:
        child = start(executor)
        created.set()
        time.sleep(0.3)
        return child

    monkeypatch.setattr(ProcessExecutor, "_start", start_slowly)
    async with running(client, slow_start.jobs, compute_max=1):
        submitted = await client.enqueue(slow_start.quick, Order(1), tenant="acme")
        await eventually(created.is_set)
        await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        assert (await finished(client, submitted.job_id)).state is JobState.CANCELLED
        assert multiprocessing.active_children() == []


@pytest.fixture
def large_worker() -> bytes:
    """Memory that the worker, which is this process, holds while its children start."""
    return b"x" * (150 * 1024 * 1024)


@pytest.mark.usefixtures("large_worker")
async def test_child_that_grew_is_replaced(client: Client) -> None:
    async with running(client, jobs, compute_max=1):
        pids = []
        for megabytes in (100, 1):
            submitted = await client.enqueue(hoard, Order(megabytes), tenant="acme")
            pids.append((await finished(client, submitted.job_id)).outcome.result)
    assert pids[0] != pids[1]


@pytest.mark.parametrize("key", ["", "page-1"])
async def test_program_that_starts_itself_in_a_child_is_named_and_does_nothing_twice(
    client: Client, database: SqliteDatabase, tmp_path: Path, key: str
) -> None:
    program = tmp_path / "program.py"
    program.write_text(STARTS_ITSELF)
    process = await asyncio.create_subprocess_exec(
        sys.executable, program, database.url, key, stderr=asyncio.subprocess.PIPE
    )
    async with asyncio.timeout(30):
        _, err = await process.communicate()
    assert [job.state for job in await client.jobs()] == [JobState.FAILED]
    assert "if __name__ == '__main__':" in err.decode()


async def test_process_that_may_start_no_child_is_named_as_the_reason(
    client: Client, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Some web servers run an application like this, and with it a worker that it starts."""
    monkeypatch.setattr(multiprocessing.current_process(), "daemon", True)
    job = (await client.enqueue(leave, Order(0), tenant="acme")).job_id
    async with running(client, jobs):
        failed = await finished(client, job)
    assert failed.outcome.error == "ConfigurationError"
    assert "daemonic" in caplog.text


def test_compute_job_that_a_child_cannot_import_is_refused(client: Client) -> None:
    local = JobRegistry()

    @local.job("local", Order, profile=Profile.COMPUTE)
    def handler(context: ComputeContext, order: Order) -> None: ...

    with pytest.raises(ConfigurationError, match="top level"):
        Worker(client, local, settings=own(client, compute_max=1))


@pytest.mark.parametrize("option", ["-", "-c"])
def test_compute_job_of_a_program_without_a_file_is_refused(option: str) -> None:
    """A notebook and an interactive shell have no file from which a child could import it."""
    program = """
from fairlane import Client, ComputeContext, JobRegistry, Profile, Worker
from support.compute_jobs import Order
jobs = JobRegistry()
@jobs.job("double", Order, profile=Profile.COMPUTE)
def double(context: ComputeContext, order: Order) -> int: ...
Worker(Client.connect("sqlite:///never-opened.sqlite3"), jobs)
"""
    result = subprocess.run(
        [sys.executable, option, program] if option == "-c" else [sys.executable, option],
        input=program,
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    assert result.returncode == 1
    assert "ConfigurationError: Compute job double " in result.stderr


async def test_reply_uses_its_protected_share_during_cpu_work(client: Client) -> None:
    async with running(client, jobs, jobs_at_once=8, compute_max=2):
        busy = [await client.enqueue(spin, Order(1500), tenant="bulk") for _ in range(6)]
        await eventually(lambda: len(multiprocessing.active_children()) >= 1)
        reply = await client.enqueue(answer, Order(1), tenant="acme")
        await finished(client, reply.job_id)
        still_busy = [await client.get(job.job_id, tenant="bulk") for job in busy]
        assert any(job and job.state is JobState.RUNNING for job in still_busy)


async def test_dedicated_workers_take_only_their_lane(client: Client) -> None:
    async with (
        running(client, jobs, jobs_at_once=8, lanes="interactive:8-8") as for_replies,
        running(client, jobs, jobs_at_once=8, lanes="standard:8-8") as for_bulk,
    ):
        for _ in range(5):
            for job, worker in ((answer, for_replies), (identify, for_bulk)):
                submitted = await client.enqueue(job, Order(1), tenant="acme")
                await finished(client, submitted.job_id)
                (entry,) = await client.history(submitted.job_id, tenant="acme")
                assert entry.actor == worker.name


async def test_busy_child_ends_with_a_killed_worker(
    client: Client, database: SqliteDatabase
) -> None:
    async with worker_process(database.url, registry="support.compute_jobs") as worker:
        submitted = await client.enqueue(inspect, Order(1), tenant="acme")
        job = await finished(client, submitted.job_id)
        child = inspect.results.decode(job.outcome.result or "").pid
        await client.enqueue(spin, Order(60_000), tenant="acme")
        assert is_alive(child)
        worker.kill()
        await worker.wait()
        await eventually(lambda: not is_alive(child))


async def test_child_ends_its_job_with_its_change(client: Client, database: SqliteDatabase) -> None:
    async with running(client, jobs, compute_max=1):
        submitted = await client.enqueue(record_and_finish, Order(7), tenant="acme")
        ended = await finished(client, submitted.job_id)
    assert (ended.state, ended.attempts, ended.outcome.result) == (JobState.SUCCEEDED, 1, "7")
    assert await database.rows("SELECT number FROM orders") == [(7,)]


async def test_worker_whose_run_was_cancelled_can_run_again(client: Client) -> None:
    events: list[WorkerEvent] = []
    worker = Worker(client, jobs, observers=[events.append])
    for number in (1, 2):
        run = asyncio.create_task(worker.run())
        submitted = await client.enqueue(double, Order(number), tenant="acme")
        job = await finished(client, submitted.job_id)
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        assert (job.state, job.outcome.result) == (JobState.SUCCEEDED, str(2 * number))
        assert submitted.job_id in {
            event.job.job_id for event in events if isinstance(event, AttemptEnded)
        }


async def test_worker_that_runs_already_is_not_started_twice(client: Client) -> None:
    worker = Worker(client, jobs)
    run = asyncio.create_task(worker.run())
    submitted = await client.enqueue(double, Order(1), tenant="acme")
    with pytest.raises(ConfigurationError, match="runs already"):
        await asyncio.wait_for(worker.run(), 5)
    assert (await finished(client, submitted.job_id)).state is JobState.SUCCEEDED
    worker.stop()
    await run
