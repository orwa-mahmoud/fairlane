"""Runs compute handlers in child processes that can be stopped one at a time."""

import asyncio
import logging
import multiprocessing
import os
import socket
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from multiprocessing.connection import wait
from multiprocessing.context import SpawnProcess
from typing import Any

from fairlane._finish import finish
from fairlane._starting import STARTING
from fairlane.domain.jobs.context import JobContext
from fairlane.domain.jobs.entities import Job, Profile, Progress
from fairlane.domain.jobs.failures import MAX_MESSAGE_LENGTH, describe
from fairlane.domain.jobs.operations import Access
from fairlane.domain.jobs.registration import JobDefinition, JobRegistry
from fairlane.errors import (
    ConfigurationError,
    FairlaneError,
    HandlerFailedError,
    HandlerProcessLostError,
    JobFailedError,
    UncertainOutcomeError,
)
from fairlane.infrastructure.execution import stop_signals
from fairlane.infrastructure.execution.child import HandlerPath, locate, serve
from fairlane.infrastructure.execution.messages import (
    Answer,
    Call,
    Done,
    Message,
    Pipe,
    Ready,
    Run,
    receive,
    send,
)

logger = logging.getLogger("fairlane.worker")

REUSABLE_GROWTH_MIB = 64
"""A child that grew further is replaced, because freed memory may not return to the system."""


@dataclass(slots=True)
class _Child:
    process: SpawnProcess
    connection: Pipe
    ready: bool = False
    """Whether it has imported the handlers."""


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
        self._child_use: dict[str, tuple[float, int]] = {}

    async def run(
        self,
        job: Job,
        definition: JobDefinition[Any, Any],
        context: JobContext,
        *,
        begun: Callable[[], None],
    ) -> str:
        child = None
        done = None
        try:
            child = await self._take()
            await self._get_ready(child)
            begun()
            done = await self._converse(child, job, definition, context)
            self._child_use[job.id] = (done.cpu_seconds, done.memory_peak_mib)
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

    def take_child_use(self, job_id: str) -> tuple[float, int] | None:
        """Return the CPU time and memory peak of the child that ran this job."""
        return self._child_use.pop(job_id, None)

    async def close(self) -> None:
        """End every child and thread. A worker that runs again starts new ones."""
        while self._idle:
            await self._stop(self._idle.pop())
        self._threads.shutdown()
        self._threads = self._new_threads()

    def _new_threads(self) -> ThreadPoolExecutor:
        # One thread per child waits on its pipe. Stopping a child needs a thread of its own.
        return ThreadPoolExecutor(2 * self._slots, thread_name_prefix="fairlane-child")

    async def _take(self) -> _Child:
        """Return an idle child, or a new one when none is left that still lives."""
        while self._idle:
            child = self._idle.pop()
            if child.process.is_alive():
                return child
            await self._stop(child)
        return await self._create()

    async def _create(self) -> _Child:
        """Start a child. One that is no longer wanted by then is stopped before this ends."""
        starting = asyncio.ensure_future(self._blocking(self._start))
        try:
            return await finish(starting)
        except asyncio.CancelledError:
            if not starting.cancelled() and starting.exception() is None:
                await self._stop(starting.result())
            raise

    async def _get_ready(self, child: _Child) -> None:
        """Wait until a new child has imported the application, which may take seconds."""
        if not child.ready:
            reply = await self._blocking(partial(self._first_message, child))
            if not isinstance(reply, Ready):
                raise TypeError(f"Expected a child to be ready, got {type(reply).__name__}.")
            child.ready = True

    def _first_message(self, child: _Child) -> Message:
        """Receive what a new child says first, or raise when it ended before.

        On Windows this process keeps the pipe open until the child takes its end of it, so the
        pipe alone would not tell that the child is gone.
        """
        either: list[Any] = [child.connection, child.process.sentinel]
        if child.connection not in wait(either):
            raise EOFError("The child process ended before it was ready.")
        return receive(child.connection, max_bytes=self._max_bytes)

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
        if multiprocessing.current_process().daemon:
            raise ConfigurationError(
                "A calculation job needs a child process. The program that started this process "
                "made it daemonic, and Python lets such a process start no child. Run a worker "
                "for these jobs with the fairlane command or in a program of its own."
            )
        ours, theirs = self._spawn.Pipe()
        process = self._spawn.Process(
            target=serve, args=(theirs, self._paths, self._max_bytes), name=STARTING
        )
        with stop_signals.held_back():
            process.start()
        theirs.close()
        return _Child(process, ours)

    async def _stop(self, child: _Child) -> None:
        """Kill a child and wait until it is gone, even while being cancelled."""

        def stop() -> None:
            child.process.kill()
            child.process.join()
            child.process.close()
            _hang_up(child.connection)

        await finish(asyncio.get_running_loop().run_in_executor(self._threads, stop))

    async def _blocking[T](self, work: Callable[[], T]) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._threads, work)


def _hang_up(connection: Pipe) -> None:
    """Close this end and wake the thread that reads from it.

    A process that the handler forked may hold the other end, and Linux would let the thread wait
    for as long as that process lives.
    """
    if sys.platform != "win32":  # Windows has no fork.
        with (
            socket.socket(fileno=os.dup(connection.fileno())) as end,
            suppress(OSError),  # Nobody holds the other end any more.
        ):
            end.shutdown(socket.SHUT_RDWR)
    connection.close()


def _path(definition: JobDefinition[Any, Any]) -> HandlerPath:
    """Find the name a child can import the job by, and prove that it works."""
    path = (definition.handler.__module__, definition.handler.__qualname__)
    locate(path)
    if not _child_can_import(definition.handler.__module__):
        raise ConfigurationError(
            f"Compute job {definition.handler.__qualname__} runs in a child process, which cannot "
            "import a program without a file, such as a notebook, an interactive shell or "
            "standard input. Put the job into a module, and the program into a file."
        )
    return path


def _child_can_import(module: str) -> bool:
    """Tell whether a child finds a module that this process has. It imports the program first."""
    program = sys.modules["__main__"]
    if program.__spec__ is not None:  # It was started by the name of its module.
        return True
    file = getattr(program, "__file__", None)
    if file is None:  # The child then goes on without the program.
        return module != program.__name__
    return bool(file != "<stdin>")
