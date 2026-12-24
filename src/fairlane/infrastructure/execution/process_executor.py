"""Runs compute handlers in child processes that can be stopped one at a time."""

import asyncio
import logging
import multiprocessing
import signal
import sys
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from multiprocessing.context import SpawnProcess
from typing import Any

from fairlane._finish import finish
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job, Profile, Progress
from fairlane.domain.jobs.failures import MAX_MESSAGE_LENGTH, describe
from fairlane.domain.jobs.operations import Access
from fairlane.domain.jobs.registration import JobDefinition, JobRegistry
from fairlane.errors import (
    FairlaneError,
    HandlerFailedError,
    HandlerProcessLostError,
    JobFailedError,
    UncertainOutcomeError,
)
from fairlane.infrastructure.execution.child import STOP_SIGNALS, HandlerPath, locate, serve
from fairlane.infrastructure.execution.messages import (
    Answer,
    Call,
    Done,
    Message,
    Pipe,
    Run,
    receive,
    send,
)

logger = logging.getLogger("fairlane.worker")

REUSABLE_GROWTH_MIB = 64
"""A child that grew further is replaced, because freed memory may not return to the system."""


@dataclass(frozen=True, slots=True)
class _Child:
    process: SpawnProcess
    connection: Pipe


class ProcessExecutor:
    """Keeps idle children for reuse and replaces any that was stopped, died or grew.

    Children are spawned, not forked, so they inherit no database connection, thread or event
    loop. ``run`` returns only after the handler ended or its process is gone, which is when its
    resources may be given to another job.
    """

    def __init__(self, registry: JobRegistry, *, slots: int, max_message_bytes: int) -> None:
        self._registry = registry
        self._max_bytes = max_message_bytes
        self._paths = {
            key: _path(registry.resolve(*key)) for key in registry.kinds_for((Profile.COMPUTE,))
        }
        self._spawn = multiprocessing.get_context("spawn")
        self._slots = slots
        self._threads = self._new_threads()
        self._idle: list[_Child] = []

    async def run(self, job: Job, definition: JobDefinition[Any, Any], context: JobContext) -> str:
        child = None
        done = None
        try:
            child = self._idle.pop() if self._idle else await self._blocking(self._start)
            done = await self._converse(child, job, definition, context)
        except (EOFError, OSError) as exc:
            raise HandlerProcessLostError(job.id) from exc
        finally:
            if child is not None:
                if done is None or done.grown_mib > REUSABLE_GROWTH_MIB:
                    await self._stop(child)
                else:
                    self._idle.append(child)
        if done.failure is not None:
            logger.error("Job %s failed in its child process:\n%s", job.id, done.traceback)
            raise HandlerFailedError(done.failure)
        return done.result

    async def close(self) -> None:
        """End every child and thread. A worker that runs again starts new ones."""
        while self._idle:
            await self._stop(self._idle.pop())
        self._threads.shutdown()
        self._threads = self._new_threads()

    def _new_threads(self) -> ThreadPoolExecutor:
        # One thread per child waits on its pipe. Stopping a child needs a thread of its own.
        return ThreadPoolExecutor(2 * self._slots, thread_name_prefix="fairlane-child")

    async def _converse(
        self, child: _Child, job: Job, definition: JobDefinition[Any, Any], context: JobContext
    ) -> Done:
        submission = job.submission
        message: Run | Answer = Run(
            job_id=job.id,
            tenant=submission.tenant,
            owner=submission.owner,
            attempt=job.attempts,
            idempotency_key=submission.idempotency_key,
            kind=definition.options.kind,
            version=definition.options.version,
            payload=submission.payload,
        )
        while True:
            reply = await self._blocking(partial(self._exchange, child, message, context))
            if isinstance(reply, Done):
                return reply
            if not isinstance(reply, Call):
                raise TypeError(f"Expected a request, got {type(reply).__name__}.")
            message = await self._answer(reply, context)

    async def _answer(self, call: Call, context: JobContext) -> Answer:
        """Run an operation the child asked for by its registered name."""
        try:
            operation = self._registry.operation(call.operation)
            write = context.finish if call.ends else context.write
            run = context.read if call.access is Access.READ else write
            return Answer(value=await run(operation, *call.arguments, **call.keywords))
        except UncertainOutcomeError as exc:
            return Answer(failed=True, uncertain=str(exc)[:MAX_MESSAGE_LENGTH])
        except JobFailedError as exc:
            failure = describe(exc)
            refusal = {
                "message": str(exc)[:MAX_MESSAGE_LENGTH],
                "code": failure.code,
                "retry": not failure.final,
                "retry_after_seconds": failure.retry_after_seconds,
            }
            return Answer(failed=True, refusal=refusal)
        except FairlaneError:
            logger.exception("Operation %r failed for job %s", call.operation, context.job_id)
            return Answer(failed=True)

    def _exchange(self, child: _Child, message: Run | Answer, context: JobContext) -> Message:
        """Send a message and wait for the reply, passing on the progress that comes before it."""
        send(child.connection, message, max_bytes=self._max_bytes)
        while isinstance(reply := receive(child.connection, max_bytes=self._max_bytes), Progress):
            context.progress(reply.percent, reply.text)
        return reply

    def _start(self) -> _Child:
        ours, theirs = self._spawn.Pipe()
        process = self._spawn.Process(
            target=serve, args=(theirs, self._paths, self._max_bytes), name="fairlane-compute"
        )
        with _stop_signals_held_back():
            process.start()
        theirs.close()
        return _Child(process, ours)

    async def _stop(self, child: _Child) -> None:
        """Kill a child and wait until it is gone, even while being cancelled."""

        def stop() -> None:
            child.process.kill()
            child.process.join()
            child.process.close()
            child.connection.close()

        await finish(asyncio.get_running_loop().run_in_executor(self._threads, stop))

    async def _blocking[T](self, work: Callable[[], T]) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._threads, work)


@contextmanager
def _stop_signals_held_back() -> Iterator[None]:
    """Let a child that starts in this thread get no signal to stop before it is ready for one."""
    if sys.platform == "win32":
        yield
        return
    before = signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, before)


def _path(definition: JobDefinition[Any, Any]) -> HandlerPath:
    """Find the name a child can import the job by, and prove that it works."""
    path = (definition.handler.__module__, definition.handler.__qualname__)
    locate(path)
    return path
