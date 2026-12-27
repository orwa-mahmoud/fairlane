"""The child process that runs compute handlers."""

import json
import os
import threading
import time
import traceback
from collections.abc import Mapping, Sequence
from dataclasses import replace
from importlib import import_module
from multiprocessing import parent_process
from multiprocessing.connection import wait
from typing import Any

from fairlane import _starting
from fairlane.domain.jobs.context import ComputeContext
from fairlane.domain.jobs.entities import Progress
from fairlane.domain.jobs.failures import describe
from fairlane.domain.jobs.operations import Operation, require_registered
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import (
    ConfigurationError,
    JobFailedError,
    OperationError,
    UncertainOutcomeError,
)
from fairlane.infrastructure.execution import stop_signals
from fairlane.infrastructure.execution.memory import peak_mib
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

type HandlerPath = tuple[str, str]
"""The module and the name under which a job is defined in it."""


def locate(path: HandlerPath) -> JobDefinition[Any, Any]:
    """Import a job that the worker registered. Job data never reaches this function."""
    module, name = path
    found = getattr(import_module(module), name, None)
    if not isinstance(found, JobDefinition):
        raise ConfigurationError(
            f"Compute job {module}.{name} must be a function at the top level of its module that "
            "is decorated with job(...) there, because a child process imports it by name."
        )
    return found


def serve(connection: Pipe, paths: Mapping[tuple[str, int], HandlerPath], max_bytes: int) -> None:
    """Run jobs one after another until the worker closes the connection."""
    stop_signals.outlast()
    _starting.is_ready()
    threading.Thread(target=_exit_with_parent, daemon=True).start()
    definitions = {key: locate(path) for key, path in paths.items()}
    started_at_mib = peak_mib()
    send(connection, Ready(), max_bytes=max_bytes)
    while True:
        try:
            message = receive(connection, max_bytes=max_bytes)
        except EOFError:
            return
        if not isinstance(message, Run):
            raise TypeError(f"Expected a job, got {type(message).__name__}.")
        cpu_started = time.process_time()
        done = _run(connection, definitions[message.kind, message.version], message, max_bytes)
        peak = peak_mib()
        grown = max(0, peak - started_at_mib)
        send(
            connection,
            Done(
                result=done.result,
                failure=done.failure,
                traceback=done.traceback,
                grown_mib=grown,
                cpu_seconds=max(0.0, time.process_time() - cpu_started),
                memory_peak_mib=peak,
            ),
            max_bytes=max_bytes,
        )


class _Conversation:
    """What the handler of one job says to the worker, one message at a time.

    A handler may use several threads, and each has to get the answer to its own question. A thread
    that outlives the job says nothing more, because the next job uses the same connection.
    """

    def __init__(self, connection: Pipe, job_id: str, max_bytes: int) -> None:
        self._connection = connection
        self._job_id = job_id
        self._max_bytes = max_bytes
        self._turn = threading.Lock()
        self._ended = False

    def end(self) -> None:
        """Let nothing more through, once the message under way has its answer."""
        with self._turn:
            self._ended = True

    def report(self, progress: Progress) -> None:
        with self._turn:
            if not self._ended:
                send(self._connection, progress, max_bytes=self._max_bytes)

    def operate(
        self,
        operation: Operation[..., Any],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        ends: bool,
    ) -> Any:
        require_registered(operation)
        call = Call(
            operation=operation.name,
            access=operation.access,
            arguments=arguments,
            keywords=keywords,
            ends=ends,
        )
        answer = self._ask(call)
        if not isinstance(answer, Answer):
            raise OperationError(operation.name)
        if answer.uncertain is not None:
            raise UncertainOutcomeError(answer.uncertain)
        if answer.refusal is not None:
            raise JobFailedError(**answer.refusal)
        if answer.failed:
            raise OperationError(operation.name)
        return answer.value

    def _ask(self, call: Call) -> Message:
        with self._turn:
            if self._ended:
                raise ConfigurationError(
                    f"Job {self._job_id} has ended, so {call.operation!r} cannot run for it. A "
                    "handler must wait for its threads before it returns."
                )
            send(self._connection, call, max_bytes=self._max_bytes)
            return receive(self._connection, max_bytes=self._max_bytes)


def _run(connection: Pipe, definition: JobDefinition[Any, Any], job: Run, max_bytes: int) -> Done:
    conversation = _Conversation(connection, job.job_id, max_bytes)
    context = ComputeContext(
        job_id=job.job_id,
        tenant=job.tenant,
        owner=job.owner,
        attempt=job.attempt,
        idempotency_key=job.idempotency_key,
        operate=conversation.operate,
        report=conversation.report,
    )
    try:
        payload = definition.payloads.decode(job.payload)
        value = definition.compute_handler(context, payload)
        return Done(result=definition.results.encode(value, max_bytes=max_bytes))
    except KeyboardInterrupt:
        raise
    except BaseException as exc:
        # Also sys.exit, and what a library in another language raises when it crashes.
        failure = describe(exc)
        trace = _end_of(traceback.format_exc(), max_bytes)
        return Done(
            failure=replace(failure, note=_start_of(failure.note, max_bytes)), traceback=trace
        )
    finally:
        conversation.end()


def _start_of(text: str, max_bytes: int) -> str:
    """Keep as much of the start of a text as fits into ``max_bytes`` of JSON."""
    return _end_of(text[::-1], max_bytes)[::-1]


def _end_of(text: str, max_bytes: int) -> str:
    """Keep as much of the end of a text as fits into ``max_bytes`` of JSON."""
    kept = text[-max_bytes:]
    while (size := len(json.dumps(kept)) - len('""')) > max_bytes:
        kept = kept[len(kept) - len(kept) * max_bytes // size :]
    return kept


def _exit_with_parent() -> None:
    """End a busy child whose worker died, so it cannot run on unattended."""
    parent = parent_process()
    if parent is not None:
        wait([parent.sentinel])
        os._exit(1)
