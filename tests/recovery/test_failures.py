"""Retries, timeouts, cancellation and operator actions."""

import asyncio
import re
import sqlite3
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from enum import StrEnum
from typing import Any

import pytest
import pytest_asyncio

from fairlane import (
    Client,
    ErrorCode,
    Job,
    JobContext,
    JobEvent,
    JobRegistry,
    JobState,
    Resolution,
    RetryPolicy,
    Settings,
    Worker,
)
from fairlane.domain.jobs.ports import Settlement
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import (
    EffectNotAppliedError,
    InvalidTransitionError,
    JobFailedError,
    StaleJobError,
    StoreError,
    UncertainOutcomeError,
)
from support.databases import Database, SqliteDatabase
from support.jobs import Message
from support.workers import eventually, finished, own, running

AT_ONCE = RetryPolicy(first_delay_seconds=0)
type Handler = Callable[[JobContext], Awaitable[None]]


@pytest_asyncio.fixture
async def client(database: Database) -> AsyncIterator[Client]:
    # The outages below lock a SQLite file. A server needs longer than that to accept a login.
    wait = 0.05 if isinstance(database, SqliteDatabase) else 5
    settings = Settings(poll_seconds=0.02, lease_seconds=0.5, database_wait_seconds=wait)
    async with Client.connect(database.url, settings=settings) as connected:
        await connected.migrate()
        yield connected


def define(
    jobs: JobRegistry, handler: Handler, *, attempts: int = 3, timeout: float | None = None
) -> JobDefinition[Message, None]:
    @jobs.job("task", Message, max_attempts=attempts, retry=AT_ONCE, timeout_seconds=timeout)
    async def task(context: JobContext, payload: Message) -> None:
        await handler(context)

    return task


async def events(client: Client, job_id: str) -> list[JobEvent]:
    return [entry.event for entry in await client.history(job_id, tenant="acme")]


async def test_repeated_failure_ends_queryable_and_one_operator_may_retry(client: Client) -> None:
    jobs = JobRegistry()
    healthy = False

    async def handler(context: JobContext) -> None:
        if not healthy:
            raise JobFailedError("the mail server refused the message")

    task = define(jobs, handler, attempts=2)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        failed = await finished(client, submitted.job_id)
        assert failed.state is JobState.FAILED
        assert failed.outcome.error == "JobFailedError: the mail server refused the message"
        healthy = True
        await client.retry(failed, actor="orla", reason="server repaired")
        with pytest.raises((StaleJobError, InvalidTransitionError)):
            await client.retry(failed, actor="someone else")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 3)
    assert await events(client, job.id) == [
        JobEvent.RETRYING,
        JobEvent.FAILED,
        JobEvent.RETRIED,
        JobEvent.SUCCEEDED,
    ]
    retried = (await client.history(job.id, tenant="acme"))[2]
    assert (retried.actor, retried.note) == ("orla", "server repaired")


async def test_error_that_a_retry_cannot_fix_fails_at_once(client: Client) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        raise JobFailedError("no such customer", retry=False)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.FAILED, 1)


async def _waits_for_a_cancelled_task(context: JobContext) -> None:
    other = asyncio.create_task(asyncio.sleep(60))
    other.cancel()
    await other


async def _exits(context: JobContext) -> None:
    raise SystemExit(2)


@pytest.mark.parametrize(
    ("handler", "error"),
    [(_waits_for_a_cancelled_task, "CancelledError"), (_exits, "SystemExit")],
)
async def test_handler_that_stops_itself_has_failed(
    client: Client, handler: Handler, error: str
) -> None:
    """It would otherwise run again for ever, or end the worker with all its jobs."""
    jobs = JobRegistry()
    task = define(jobs, handler, attempts=2)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts, job.outcome.error) == (JobState.FAILED, 2, error)
    assert await events(client, job.id) == [JobEvent.RETRYING, JobEvent.FAILED]


NOT_TEXT: Any = 429


class Reason(StrEnum):
    CARD_EXPIRED = "CARD_EXPIRED"


class CardError(JobFailedError):
    pass


class PanicError(BaseException):
    """No Exception, as when a library that is written in another language crashes."""


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (JobFailedError("paid by a card of 2019", code="CARD_EXPIRED"), "CARD_EXPIRED"),
        (JobFailedError("paid by a card of 2019", code=Reason.CARD_EXPIRED), "CARD_EXPIRED"),
        (CardError("declined"), "CardError"),
        (ValueError("private"), "ValueError"),
        (PanicError("index out of bounds"), "PanicError"),
        (JobFailedError("too long", code="x" * 201), "JobFailedError"),
        (JobFailedError("not a text", code=NOT_TEXT), "JobFailedError"),
        (UncertainOutcomeError("no answer"), ErrorCode.UNKNOWN_OUTCOME),
    ],
)
async def test_every_error_gives_its_job_a_code(
    client: Client, error: BaseException, code: str
) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        raise error

    task = define(jobs, handler, attempts=2)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.outcome.error_code == code
    if isinstance(error, JobFailedError):
        assert job.outcome.error == f"{type(error).__name__}: {error}"
    assert job.attempts == (1 if job.state is JobState.UNCERTAIN else 2)


class DeclinedError(JobFailedError):
    """Leaves out the call of ``super().__init__``, which Python allows."""

    def __init__(self, card: str) -> None:
        self.card = card


class NamelessError(JobFailedError):
    def __str__(self) -> str:
        raise LookupError("no text")


@pytest.mark.parametrize(
    ("error", "note"),
    [
        (DeclinedError("4242"), "DeclinedError: 4242"),
        (NamelessError("x"), "NamelessError: The error could not be turned into text."),
    ],
)
async def test_an_error_class_with_a_mistake_ends_the_attempt(
    client: Client, error: JobFailedError, note: str
) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        raise error

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.outcome.error) == (JobState.FAILED, note)
    assert job.outcome.error_code == type(error).__name__


@pytest.mark.parametrize(
    ("raised", "state", "attempts", "note"),
    [
        (JobFailedError("no such customer", retry=False), JobState.FAILED, 1, "no such customer"),
        (UncertainOutcomeError("no answer"), JobState.UNCERTAIN, 1, "no answer"),
        (JobFailedError("rate limited"), JobState.FAILED, 2, "rate limited"),
    ],
)
async def test_error_of_a_task_group_keeps_what_it_says_about_the_job(
    client: Client, raised: Exception, state: JobState, attempts: int, note: str
) -> None:
    jobs = JobRegistry()

    async def fail(error: Exception) -> None:
        raise error

    async def handler(context: JobContext) -> None:
        async with asyncio.TaskGroup() as outer:
            outer.create_task(fail(ValueError("private")))
            async with asyncio.TaskGroup() as inner:
                inner.create_task(fail(raised))

    task = define(jobs, handler, attempts=2)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (state, attempts)
    assert job.outcome.error is not None
    assert note in job.outcome.error


async def test_job_that_succeeds_after_an_error_has_no_code(client: Client) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        if context.attempt == 1:
            raise JobFailedError("busy", code="BUSY")

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 2)
    assert (job.outcome.error, job.outcome.error_code) == (None, None)


async def test_last_attempt_that_reaches_the_time_limit_has_its_code(client: Client) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        await asyncio.Event().wait()

    task = define(jobs, handler, attempts=2, timeout=0.05)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.FAILED, 2)
    assert job.outcome.error_code == ErrorCode.TIMED_OUT


@pytest.mark.parametrize("stop", ["cancel", "shutdown", "time limit"])
async def test_a_stopped_job_ends_the_same_when_its_handler_fails_to_clean_up(
    client: Client, stop: str, caplog: pytest.LogCaptureFixture
) -> None:
    jobs = JobRegistry()
    started = asyncio.Event()

    async def handler(context: JobContext) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            raise RuntimeError("the connection was closed already")

    task = define(jobs, handler, attempts=1, timeout=0.05 if stop == "time limit" else None)
    submitted = await client.enqueue(task, Message("a"), tenant="acme")
    async with running(client, jobs, drain_seconds=0.05):
        await asyncio.wait_for(started.wait(), 10)
        if stop == "cancel":
            await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        if stop != "shutdown":
            await finished(client, submitted.job_id)
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.attempts, job.outcome.error_code) == {
        "cancel": (JobState.CANCELLED, 1, None),
        "shutdown": (JobState.WAITING, 0, None),
        "time limit": (JobState.FAILED, 1, ErrorCode.TIMED_OUT),
    }[stop]
    assert "the connection was closed already" in caplog.text


@pytest.mark.parametrize("goes_on", [False, True])
async def test_a_task_group_that_fails_is_no_stop(client: Client, goes_on: bool) -> None:
    """A task group cancels the task that waits for it, and Python 3.12 does not take that back."""
    jobs = JobRegistry()

    async def fail() -> None:
        raise ValueError("no such customer")

    async def handler(context: JobContext) -> None:
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(fail())
        except* ValueError:
            if not goes_on:
                raise
        await asyncio.Event().wait()

    task = define(jobs, handler, attempts=2, timeout=0.1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.FAILED, 2)
    assert job.outcome.error_code == (ErrorCode.TIMED_OUT if goes_on else "ExceptionGroup")


@pytest.mark.parametrize("stop", ["shutdown", "time limit"])
async def test_a_handler_that_is_stopped_can_still_say_what_becomes_of_its_job(
    client: Client, stop: str
) -> None:
    jobs = JobRegistry()
    started = asyncio.Event()

    async def handler(context: JobContext) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise JobFailedError("half of it was sent", code="HALF_SENT", retry=False) from None

    task = define(jobs, handler, timeout=0.05 if stop == "time limit" else None)
    submitted = await client.enqueue(task, Message("a"), tenant="acme")
    async with running(client, jobs, drain_seconds=0.05):
        await asyncio.wait_for(started.wait(), 10)
        if stop != "shutdown":
            await finished(client, submitted.job_id)
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.outcome.error_code) == (JobState.FAILED, "HALF_SENT")


class UnreadableError(Exception):
    def __str__(self) -> str:
        raise RuntimeError("no text")


@pytest.mark.parametrize("keeps", [False, True])
async def test_message_of_an_error_is_stored_only_when_asked(client: Client, keeps: bool) -> None:
    jobs = JobRegistry()
    errors = [ValueError("no user اسم@example.com"), UnreadableError(), KeyError()]

    async def handler(context: JobContext) -> None:
        raise errors[context.attempt - 1]

    task = define(jobs, handler)
    async with running(client, jobs, keep_error_messages=keeps):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    history = await client.history(job.id, tenant="acme")
    assert job.outcome.error == "KeyError"
    assert [entry.note for entry in history] == ["ValueError", "UnreadableError", "KeyError"]
    kept = ["no user اسم@example.com", "The error could not be turned into text.", None]
    assert [entry.message for entry in history] == (kept if keeps else [None] * 3)
    assert "example.com" not in repr(history)


@pytest.mark.parametrize("kind", [ValueError, JobFailedError])
async def test_error_with_any_text_ends_the_attempt(client: Client, kind: type[Exception]) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        raise kind("a\0b\x1b[2J\ud800\r\nline two\n" + "\N{GRINNING FACE}" * 2000)

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs, keep_error_messages=True):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    (failed,) = await client.history(job.id, tenant="acme")
    assert failed.event is JobEvent.FAILED
    start = "a\ufffdb\ufffd[2J\ufffd\nline two\n\N{GRINNING FACE}"
    if kind is JobFailedError:
        assert (failed.note or "").startswith(f"JobFailedError: {start}")
        assert failed.message is None
    else:
        assert failed.message is not None
        assert failed.message.startswith(start)
        assert (failed.message[-1], len(failed.message)) == ("…", 999)  # One line end was two.


async def test_interrupted_step_keeps_the_message_of_its_error(client: Client) -> None:
    jobs = JobRegistry()

    async def send() -> None:
        raise ConnectionError("smtp.internal hung up")

    async def handler(context: JobContext) -> None:
        await context.step("send", send, repeatable=False)

    task = define(jobs, handler)
    async with running(client, jobs, keep_error_messages=True):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.state is JobState.UNCERTAIN
    assert "smtp.internal" not in (job.outcome.error or "")
    assert (await client.history(job.id, tenant="acme"))[-1].message == "smtp.internal hung up"


async def test_timeout_stops_the_attempt_and_retries(client: Client) -> None:
    jobs = JobRegistry()

    async def handler(context: JobContext) -> None:
        if context.attempt == 1:
            await asyncio.Event().wait()

    task = define(jobs, handler, timeout=0.05)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.state is JobState.SUCCEEDED
    first = (await client.history(job.id, tenant="acme"))[0]
    assert first.note == "AttemptTimeoutError: The attempt was stopped after 0.05 seconds."


async def test_failed_send_is_retried_only_when_it_certainly_did_not_happen(
    client: Client,
) -> None:
    jobs = JobRegistry()
    tries = 0

    async def send() -> str:
        nonlocal tries
        tries += 1
        if tries == 1:
            raise EffectNotAppliedError("connection refused")
        raise ConnectionResetError

    async def handler(context: JobContext) -> None:
        await context.step("send", send, repeatable=False)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
        assert (job.state, tries) == (JobState.UNCERTAIN, 2)
        assert "'send'" in (job.outcome.error or "")
        with pytest.raises(InvalidTransitionError):
            await client.retry(job, actor="orla")
        resolved = await client.resolve(job, Resolution.SUCCEEDED, actor="orla")
    assert resolved.state is JobState.SUCCEEDED
    assert (resolved.outcome.error, resolved.outcome.error_code) == (None, None)


async def test_send_that_broke_off_is_uncertain_beside_one_that_worked(client: Client) -> None:
    jobs = JobRegistry()
    sending, text_sent = asyncio.Event(), asyncio.Event()

    async def send_mail() -> None:
        sending.set()
        await text_sent.wait()
        raise ConnectionResetError

    async def send_text() -> None: ...

    async def handler(context: JobContext) -> None:
        mail = asyncio.create_task(context.step("mail", send_mail, repeatable=False))
        await sending.wait()
        await context.step("text", send_text, repeatable=False)
        text_sent.set()
        await mail

    task = define(jobs, handler, attempts=1)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.state is JobState.UNCERTAIN
    assert job.outcome.error is not None
    assert "'mail'" in job.outcome.error


@pytest.mark.parametrize("stopped_by", ["shutdown", "cancellation", "timeout"])
async def test_attempt_stopped_during_a_send_waits_for_an_operator(
    client: Client, stopped_by: str
) -> None:
    jobs = JobRegistry()
    sending = asyncio.Event()
    sent: list[int] = []

    async def handler(context: JobContext) -> None:
        async def send() -> None:
            sent.append(context.attempt)
            sending.set()
            await asyncio.Event().wait()

        await context.step("send", send, repeatable=False)

    # Long enough for a slow server to note that the send begins, so the time ends during the send.
    task = define(jobs, handler, timeout=1 if stopped_by == "timeout" else None)
    submitted = await client.enqueue(task, Message("a"), tenant="acme")
    async with running(client, jobs, drain_seconds=0.05):
        await sending.wait()
        if stopped_by == "cancellation":
            await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        if stopped_by != "shutdown":
            await finished(client, submitted.job_id)
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.outcome.error_code) == (JobState.UNCERTAIN, ErrorCode.UNKNOWN_OUTCOME)
    assert "'send'" in (job.outcome.error or "")
    async with running(client, jobs):
        await client.resolve(job, Resolution.CONTINUE, actor="orla")
        assert (await finished(client, job.id)).state is JobState.SUCCEEDED
    assert sent == [1]


async def test_finished_step_is_not_repeated_by_a_later_attempt(client: Client) -> None:
    jobs = JobRegistry()
    downloads = 0
    seen = []

    async def download() -> dict[str, str]:
        nonlocal downloads
        downloads += 1
        return {"path": "/reports/7"}

    async def handler(context: JobContext) -> None:
        seen.append(await context.step("download", download))
        if context.attempt == 1:
            raise RuntimeError

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        await finished(client, submitted.job_id)
    assert downloads == 1
    assert seen == [{"path": "/reports/7"}] * 2


async def test_step_whose_result_cannot_be_stored_is_explained(
    client: Client, caplog: pytest.LogCaptureFixture
) -> None:
    jobs = JobRegistry()

    async def send() -> Any:
        return Response()

    class Response:
        """What a mail library returns."""

    async def handler(context: JobContext) -> None:
        await context.step("send", send, repeatable=False)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert job.state is JobState.UNCERTAIN
    assert re.search("Step 'send' returned .*Response", caplog.text)
    assert "Database operation" not in caplog.text


async def test_cancelling_is_confirmed_only_after_the_handler_stops(client: Client) -> None:
    jobs = JobRegistry()
    started, may_stop = asyncio.Event(), asyncio.Event()

    async def handler(context: JobContext) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await may_stop.wait()

    task = define(jobs, handler)
    waiting = await client.enqueue(task, Message("a"), tenant="acme")
    cancelled = await client.cancel(waiting.job_id, tenant="acme", actor="orla")
    assert cancelled.state is JobState.CANCELLED
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("b"), tenant="acme")
        await started.wait()
        asked = await client.cancel(submitted.job_id, tenant="acme", actor="orla")
        assert (asked.state, asked.cancel_requested) == (JobState.RUNNING, True)
        may_stop.set()
        job = await finished(client, submitted.job_id)
    assert job.state is JobState.CANCELLED
    assert await events(client, job.id) == [JobEvent.CANCEL_REQUESTED, JobEvent.CANCELLED]
    with pytest.raises(InvalidTransitionError):
        await client.cancel(job.id, tenant="acme", actor="orla")


async def test_cancelling_can_spare_a_job_that_started_since_it_was_read(client: Client) -> None:
    jobs = JobRegistry()
    started, finish = asyncio.Event(), asyncio.Event()

    async def handler(context: JobContext) -> None:
        started.set()
        await finish.wait()

    task = define(jobs, handler)
    unchanged, picked = [
        await client.get(
            (await client.enqueue(task, Message(text), tenant="acme")).job_id, tenant="acme"
        )
        for text in "ab"
    ]
    assert unchanged is not None
    assert picked is not None

    async def cancel(seen: Job) -> Job:
        return await client.cancel(seen.id, tenant="acme", generation=seen.generation, actor="orla")

    assert (await cancel(unchanged)).state is JobState.CANCELLED
    async with running(client, jobs):
        await started.wait()
        with pytest.raises(StaleJobError):
            await cancel(picked)
        now = await client.get(picked.id, tenant="acme")
        assert now is not None
        assert (now.state, now.cancel_requested) == (JobState.RUNNING, False)
        finish.set()
        assert (await finished(client, picked.id)).state is JobState.SUCCEEDED
    assert await events(client, picked.id) == [JobEvent.SUCCEEDED]


async def test_shutdown_drains_then_returns_the_rest_uncounted(database: Database) -> None:
    jobs = JobRegistry()
    started, both_running, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def handler(context: JobContext) -> None:
        if context.attempt == 1 and not started.is_set():
            started.set()
            await finish.wait()
        else:
            both_running.set()
            await asyncio.Event().wait()

    task = define(jobs, handler)
    settings = Settings(poll_seconds=0.02, drain_seconds=0.2)
    async with Client.connect(database.url, settings=settings) as client:
        await client.migrate()
        quick = await client.enqueue(task, Message("a"), tenant="acme")
        worker = Worker(client, jobs, settings=own(client))
        run = asyncio.create_task(worker.run())
        await started.wait()
        slow = await client.enqueue(task, Message("b"), tenant="acme")
        await both_running.wait()
        worker.stop()
        late = await client.enqueue(task, Message("c"), tenant="acme")
        finish.set()
        await run
        states = [
            await client.get(submitted.job_id, tenant="acme") for submitted in (quick, slow, late)
        ]
    assert [job and (job.state, job.attempts) for job in states] == [
        (JobState.SUCCEEDED, 1),
        (JobState.WAITING, 0),
        (JobState.WAITING, 0),
    ]


@pytest.mark.engine("sqlite")
async def test_outcome_survives_a_short_database_outage(
    client: Client, database: SqliteDatabase
) -> None:
    jobs = JobRegistry()
    started, finish = asyncio.Event(), asyncio.Event()

    async def handler(context: JobContext) -> None:
        started.set()
        await finish.wait()

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        await started.wait()
        blocker = sqlite3.connect(database.path, isolation_level=None)
        blocker.execute("BEGIN IMMEDIATE")
        finish.set()
        await asyncio.sleep(0.15)  # Longer than the store waits for a lock.
        blocker.rollback()
        blocker.close()
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 1)


async def test_work_that_ended_is_not_repeated_when_its_worker_stops_during_an_outage(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    jobs = JobRegistry()
    settle = client.store.settle
    refusals = 0
    draining = True

    async def handler(context: JobContext) -> None: ...

    async def refuse(endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        nonlocal refusals
        if draining:
            refusals += 1
            raise StoreError("The database cannot be reached.")
        return await settle(endings)

    monkeypatch.setattr(client.store, "settle", refuse)
    submitted = await client.enqueue(define(jobs, handler), Message("a"), tenant="acme")
    worker = Worker(client, jobs, settings=own(client, lease_seconds=30.0))
    run = asyncio.create_task(worker.run())
    await eventually(lambda: refusals > 1)
    run.cancel()  # As the end of the drain time does.
    await asyncio.sleep(0)
    draining = False
    with pytest.raises(asyncio.CancelledError):
        await run
    job = await client.get(submitted.job_id, tenant="acme")
    assert job is not None
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 1)


@pytest.mark.engine("sqlite")
async def test_worker_stops_a_job_it_can_no_longer_prove_it_owns(
    client: Client, database: SqliteDatabase
) -> None:
    jobs = JobRegistry()
    attempts: list[int] = []
    stopped: list[int] = []

    async def handler(context: JobContext) -> None:
        attempts.append(context.attempt)
        if context.attempt == 1:
            try:
                await asyncio.Event().wait()
            finally:
                stopped.append(context.attempt)

    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        await eventually(lambda: attempts == [1])
        blocker = sqlite3.connect(database.path, isolation_level=None)
        blocker.execute("BEGIN IMMEDIATE")
        await eventually(lambda: stopped == [1])
        blocker.rollback()
        blocker.close()
        job = await finished(client, submitted.job_id)
    assert (job.state, attempts) == (JobState.SUCCEEDED, [1, 2])
    assert await events(client, job.id) == [JobEvent.LEASE_LOST, JobEvent.SUCCEEDED]


async def test_leases_outlive_two_renewals_that_fail(
    client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    renew = client.store.renew
    renewals = 0
    renewed = asyncio.Event()

    async def fail_twice(*arguments: Any, **keywords: Any) -> Mapping[str, Job]:
        nonlocal renewals
        renewals += 1
        if renewals <= 2:
            raise StoreError("the database is away")
        kept = await renew(*arguments, **keywords)
        renewed.set()
        return kept

    async def handler(context: JobContext) -> None:
        await renewed.wait()

    monkeypatch.setattr(client.store, "renew", fail_twice)
    jobs = JobRegistry()
    task = define(jobs, handler)
    async with running(client, jobs, lease_seconds=1.5):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 1)


@pytest.mark.parametrize("wait", [float("nan"), float("inf"), 1.7e12, "30", -30])
async def test_wait_that_is_no_time_leaves_the_next_attempt_to_the_retry_policy(
    client: Client, wait: Any, caplog: pytest.LogCaptureFixture
) -> None:
    async def handler(context: JobContext) -> None:
        if context.attempt == 1:
            raise JobFailedError("rate limited", retry_after_seconds=wait)

    jobs = JobRegistry()
    task = define(jobs, handler)
    async with running(client, jobs):
        submitted = await client.enqueue(task, Message("a"), tenant="acme")
        job = await finished(client, submitted.job_id)
    assert (job.state, job.attempts) == (JobState.SUCCEEDED, 2)
    assert repr(wait) in caplog.text


def test_backoff_grows_to_its_cap_and_spreads() -> None:
    policy = RetryPolicy(first_delay_seconds=2, multiplier=3, longest_delay_seconds=60)
    assert [policy.delay(attempt, spread=0) for attempt in (1, 2, 3, 4, 500)] == [2, 6, 18, 54, 60]
    assert policy.delay(2, spread=1) == 3


@pytest.mark.parametrize(
    ("first", "multiplier", "attempt", "wait"),
    [
        (1, 1e6, 60, 300),  # Grown beyond what a float holds.
        (1, float("inf"), 2, 300),
        (0, 1e6, 60, 0),
        (0, float("inf"), 2, 0),
        (1, 1.01, 600, 300),  # A slow growth reaches the cap too.
    ],
)
def test_backoff_holds_its_cap_after_many_attempts(
    first: float, multiplier: float, attempt: int, wait: float
) -> None:
    policy = RetryPolicy(first_delay_seconds=first, multiplier=multiplier)
    assert policy.delay(attempt, spread=0) == wait
