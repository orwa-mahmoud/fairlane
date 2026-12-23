"""Where the time of one job goes: each call of the store, its statements and its commits."""

import asyncio
import re
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AbstractAsyncContextManager, ExitStack, asynccontextmanager, contextmanager
from contextvars import ContextVar
from functools import partial
from typing import Any, Final
from unittest.mock import patch

from benchmarks.measure import Trial, measured
from benchmarks.workloads import (
    Request,
    Site,
    fill,
    registry,
    submit,
    until,
    warm_up,
    working,
)
from fairlane import Client, JobState
from fairlane.domain.scheduling.weighted_picker import WeightedPicker
from fairlane.infrastructure.persistence.sql_base import SqlBase

CALLS: Final = (
    "enqueue",
    "ready",
    "claim",
    "settle",
    "reclaim",
    "cancel_requests",
    "run_schedules",
)
"""What a client and a worker ask of their store on behalf of ordinary jobs."""
SESSIONS: Final = ("_read", "_read_queue", "_write")
"""Where a store lends a connection, for one transaction."""
PAUSE_SECONDS: Final = 0.1
"""Between two single jobs, so that the first has ended and the worker waits again."""
_STATEMENT: Final = re.compile(r"\W*(\w+)(?:.*?\bfairlane_(\w+))?", re.DOTALL)

_call: ContextVar[str] = ContextVar("call", default="other")


class Stopwatch:
    """Adds up how long each named step took and how often it ran."""

    def __init__(self) -> None:
        self.seconds: defaultdict[str, float] = defaultdict(float)
        self.times: defaultdict[str, int] = defaultdict(int)

    @contextmanager
    def timing(self, step: str) -> Iterator[None]:
        started = time.perf_counter()
        try:
            yield
        finally:
            self.seconds[step] += time.perf_counter() - started
            self.times[step] += 1


async def steps(site: Site, trial: Trial) -> None:
    """Split the time of ``jobs`` short jobs into steps while ``queue_depth`` jobs wait."""
    jobs, options = registry(site), site.options
    watch = Stopwatch()
    async with site.client() as client:
        await client.migrate()
        await fill(site, client, jobs, [Request("a", None)] * (options.queue_depth + options.jobs))
        with watched(client, watch), measured(trial, [client]):
            began = time.monotonic()
            async with working(
                client, jobs, tasks=options.concurrency, tenant_limit=options.tenant_limit
            ):
                await until(lambda: len(site.started) >= options.jobs)
        counts = await client.counts(tenant="a")
    trial.completed_jobs = counts[JobState.SUCCEEDED]
    _note(trial, watch)
    trial.expected_samples = options.jobs
    for started in sorted(site.started.values())[: options.jobs]:
        trial.add("start after the worker began", started - began)


async def idle_steps(site: Site, trial: Trial) -> None:
    """Split the time from a submission to the start into steps, with a worker that has no work."""
    jobs = registry(site)
    watch = Stopwatch()
    trial.expected_samples = min(site.options.jobs, 100)
    async with site.client() as client:
        await client.migrate()
        async with working(client, jobs, tasks=site.options.concurrency):
            await warm_up(site, client, jobs)
            with watched(client, watch), measured(trial, [client]):
                for _ in range(trial.expected_samples):
                    before = time.monotonic()
                    ((_, job_id),) = await submit(client, jobs, [Request("a", None)])
                    await until(partial(site.started.__contains__, job_id))
                    trial.add("start delay", site.started[job_id] - before)
                    trial.completed_jobs += 1
                    await asyncio.sleep(PAUSE_SECONDS)
    _note(trial, watch)


def _note(trial: Trial, watch: Stopwatch) -> None:
    done = trial.completed_jobs
    trial.figures["processor, ms a job"] = 1000 * trial.cost["cpu_seconds"] / done
    for step, seconds in sorted(watch.seconds.items()):
        trial.figures[f"{step}, ms a job"] = 1000 * seconds / done
        trial.figures[f"{step}, times a job"] = watch.times[step] / done


@contextmanager
def watched(client: Client, watch: Stopwatch) -> Iterator[None]:
    """Time what this client's store does and what the picker decides."""
    store: Any = client.store
    decide = WeightedPicker.pick

    def pick(*arguments: Any) -> Any:
        with watch.timing("picker"):
            return decide(*arguments)

    # A database without a way of its own to read the queue reads it like everything else.
    shared = type(store)._read_queue is SqlBase._read_queue
    sessions = [name for name in SESSIONS if name != "_read_queue" or not shared]
    with ExitStack() as stack:
        stack.enter_context(patch.object(WeightedPicker, "pick", pick))
        for name in CALLS:
            timed = _timed_call(name, getattr(store, name), watch)
            stack.enter_context(patch.object(store, name, timed))
        for name in sessions:
            lend = partial(_timed_session, getattr(store, name), watch)
            stack.enter_context(patch.object(store, name, lend))
        yield


def _timed_call(name: str, call: Callable[..., Any], watch: Stopwatch) -> Callable[..., Any]:
    async def timed(*arguments: Any, **keywords: Any) -> Any:
        token = _call.set(name)
        try:
            with watch.timing(name):
                return await call(*arguments, **keywords)
        finally:
            _call.reset(token)

    return timed


@asynccontextmanager
async def _timed_session(
    lend: Callable[..., AbstractAsyncContextManager[Any]], watch: Stopwatch, **keywords: Any
) -> AsyncIterator[Any]:
    name = _call.get()
    session = lend(**keywords)
    with watch.timing(f"{name}: borrow and begin"):
        entered = await session.__aenter__()
    try:
        yield _TimedSession(entered, name, watch)
    except BaseException as exc:
        if not await session.__aexit__(type(exc), exc, exc.__traceback__):
            raise
    else:
        with watch.timing(f"{name}: end and return"):
            await session.__aexit__(None, None, None)


class _TimedSession:
    """Times every statement by what it does and the first table it names."""

    def __init__(self, session: Any, call: str, watch: Stopwatch) -> None:
        self._session = session
        self._call = call
        self._watch = watch

    def __getattr__(self, name: str) -> Any:
        method = getattr(self._session, name)

        async def timed(sql: str, *values: object) -> Any:
            found = _STATEMENT.match(sql)
            words = " ".join(word for word in found.groups() if word) if found else sql
            with self._watch.timing(f"{self._call}: {words}"):
                return await method(sql, *values)

        return timed
