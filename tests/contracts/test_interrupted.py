"""An error between any two statements of an operation leaves everything as it was."""

from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

import pytest

from fairlane import Resolution, TenantRule
from fairlane.domain.jobs.entities import Job, JobState, JobSubmission, Progress
from fairlane.domain.jobs.ports import JobStore, OperatorAction, Settlement
from fairlane.domain.schedules.entities import Schedule
from fairlane.domain.schedules.recurrence import Recurrence
from fairlane.errors import StoreError
from fairlane.infrastructure.persistence.sql_base import Session
from support.claims import claim_one, settle_one
from support.clock import ManualClock
from support.databases import Database

ORLA = OperatorAction(actor="orla")
FAILED = Settlement(state=JobState.FAILED, error="x")
TABLES = ("jobs", "history", "steps", "idempotency_keys", "tenants", "schedules")


class LostError(StoreError):
    """The connection broke."""


class Interruption:
    """Breaks the connection of a write before one of its statements.

    A read is left alone. It may follow a write that is complete, such as the look at when the next
    schedule is due.
    """

    def __init__(self, store: JobStore, monkeypatch: pytest.MonkeyPatch) -> None:
        inner: Any = store
        self._lend: Callable[..., AbstractAsyncContextManager[Session]] = inner._write
        self._lend_to_read: Callable[[], AbstractAsyncContextManager[Session]] = inner._read
        self._left: int | None = None
        monkeypatch.setattr(store, "_write", self._write)
        monkeypatch.setattr(store, "_read", self._read)

    async def breaks(self, act: Callable[[], Awaitable[object]], *, before: int) -> bool:
        """Tell whether the operation had a statement with this number, counted from 0."""
        self._left = before
        try:
            await act()
        except LostError:
            return True
        finally:
            self._left = None
        return False

    @asynccontextmanager
    async def _write(self, **options: Any) -> AsyncIterator[Any]:
        async with self._lend(**options) as session:
            yield _Breaking(session, self._count)

    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Any]:
        left, self._left = self._left, None
        try:
            async with self._lend_to_read() as session:
                yield session
        finally:
            self._left = left

    def _count(self) -> None:
        if self._left is not None:
            if self._left == 0:
                raise LostError("The connection broke.")
            self._left -= 1


class _Breaking:
    def __init__(self, session: Session, count: Callable[[], None]) -> None:
        self._session = session
        self._count = count

    async def run(self, sql: str, *values: object) -> int:
        self._count()
        return await self._session.run(sql, *values)

    async def rows(self, sql: str, *values: object) -> Any:
        self._count()
        return await self._session.rows(sql, *values)

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        self._count()
        await self._session.run_each(sql, rows)


class Queue:
    """Jobs in the states that the operations need, one of each."""

    def __init__(self, store: JobStore, clock: ManualClock) -> None:
        self.store = store
        self.clock = clock

    async def submit(self, name: str) -> str:
        job = JobSubmission(
            tenant=name, kind="reply", payload="{}", ordering_key=name, idempotency_key=name
        )
        return (await self.store.enqueue(job)).job_id

    async def start(self, name: str) -> Job:
        job = await claim_one(self.store, await self.submit(name))
        assert job is not None
        return job

    async def uncertain(self) -> Job:
        job = await self.start("uncertain")
        await self.store.start_step(job, "pay")
        await settle_one(self.store, job, Settlement(state=JobState.UNCERTAIN))
        return job

    async def failed(self) -> Job:
        job = await self.start("failed")
        await settle_one(self.store, job, FAILED)
        return job

    async def schedule(self) -> None:
        rule = Recurrence.parse("* * * * *", "UTC")
        job = JobSubmission(tenant="daily", kind="reply", payload="{}")
        await self.store.put_schedule(Schedule(name="daily", recurrence=rule, submission=job))

    async def lost(self) -> None:
        await self.start("lost")
        self.clock.advance(60)


async def test_nothing_is_half_done(
    store: JobStore, clock: ManualClock, database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    queue = Queue(store, clock)
    failed, uncertain = await queue.failed(), await queue.uncertain()
    waiting, cancelled = await queue.submit("waiting"), await queue.submit("cancelled")
    await queue.schedule()
    await queue.lost()  # Moves the clock on, so that the schedule is due as well.
    running, ending = await queue.start("running"), await queue.start("ending")
    rules: dict[str | None, TenantRule] = {"waiting": TenantRule(jobs=1)}
    again = Resolution.REPEAT
    operations: dict[str, Callable[[], Awaitable[object]]] = {
        "submit": lambda: queue.submit("new"),
        "claim": lambda: store.claim([waiting], owner="w", lease_seconds=30, rules=rules),
        "step": lambda: store.finish_step(running, "read", "1"),
        "progress": lambda: store.save_progress([(running, Progress(percent=5))]),
        "settle": lambda: store.settle([(ending, FAILED)]),
        "reclaim": lambda: store.reclaim(limit=5),
        "schedules": lambda: store.run_schedules(limit=5),
        "cancel": lambda: store.cancel(cancelled, tenant="cancelled", action=ORLA),
        "retry": lambda: store.retry(failed.id, tenant="failed", generation=1, action=ORLA),
        "resolve": lambda: store.resolve(
            uncertain.id, tenant="uncertain", generation=1, resolution=again, action=ORLA
        ),
    }
    interruption = Interruption(store, monkeypatch)
    for name, act in operations.items():
        before, statement = await everything(database), 0
        while await interruption.breaks(act, before=statement):
            assert await everything(database) == before, f"{name} before statement {statement}"
            statement += 1
        assert statement > 0, name
        assert await everything(database) != before, name


async def everything(database: Database) -> list[list[str]]:
    """Return the rows of every table with work in it."""
    statements = ["".join(("SELECT * FROM fairlane_", table)) for table in TABLES]
    return [sorted(map(repr, await database.rows(each))) for each in statements]
