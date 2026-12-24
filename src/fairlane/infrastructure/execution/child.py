"""The child process that runs compute handlers."""

import json
import os
import signal
import sys
import threading
import traceback
from collections.abc import Mapping, Sequence
from dataclasses import replace
from functools import partial
from importlib import import_module
from multiprocessing import parent_process
from multiprocessing.connection import wait
from typing import Any, Final

from fairlane.domain.jobs.context import ComputeContext
from fairlane.domain.jobs.failures import describe
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import ConfigurationError, OperationError
from fairlane.infrastructure.execution.memory import peak_mib
from fairlane.infrastructure.execution.messages import (
    Answer,
    Call,
    Done,
    Pipe,
    Run,
    receive,
    send,
)

LONGEST_CHARACTER: Final = 4
"""The most bytes that UTF-8 needs for one character."""

type HandlerPath = tuple[str, str]
"""The module and the name under which a job is defined in it."""


def locate(path: HandlerPath) -> JobDefinition[Any, Any]:
    """Import a job that the worker registered. Job data never reaches this function."""
    module, name = path
    found = getattr(import_module(module), name, None)
    if not isinstance(found, JobDefinition):
        raise ConfigurationError(
            f"Compute job {module}.{name} must be defined at the top level of its module, "
            "because a child process imports it by name."
        )
    return found


def serve(connection: Pipe, paths: Mapping[tuple[str, int], HandlerPath], max_bytes: int) -> None:
    """Run jobs one after another until the worker closes the connection."""
    _leave_stopping_to_the_worker()
    threading.Thread(target=_exit_with_parent, daemon=True).start()
    definitions = {key: locate(path) for key, path in paths.items()}
    started_at_mib = peak_mib()
    while True:
        try:
            message = receive(connection, max_bytes=max_bytes)
        except EOFError:
            return
        if not isinstance(message, Run):
            raise TypeError(f"Expected a job, got {type(message).__name__}.")
        done = _run(connection, definitions[message.kind, message.version], message, max_bytes)
        grown = max(0, peak_mib() - started_at_mib)
        send(
            connection,
            Done(
                result=done.result,
                failure=done.failure,
                traceback=done.traceback,
                grown_mib=grown,
            ),
            max_bytes=max_bytes,
        )


def _leave_stopping_to_the_worker() -> None:
    """Outlast the signals that a terminal or a service manager sends to every process."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if sys.platform == "win32":
        signal.signal(signal.SIGBREAK, signal.SIG_IGN)
    else:
        # A program that a handler starts would inherit an ignored signal, and nobody could
        # terminate it. It does not inherit a function.
        signal.signal(signal.SIGTERM, lambda *_: None)

        def hold_back(how: int) -> None:
            signal.pthread_sigmask(how, [signal.SIGTERM])

        def end_on_sigterm() -> None:
            """Let a handler terminate a process that it forked, however soon it does."""
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            hold_back(signal.SIG_UNBLOCK)

        os.register_at_fork(
            before=lambda: hold_back(signal.SIG_BLOCK),
            after_in_parent=lambda: hold_back(signal.SIG_UNBLOCK),
            after_in_child=end_on_sigterm,
        )


def _run(connection: Pipe, definition: JobDefinition[Any, Any], job: Run, max_bytes: int) -> Done:
    def operate(
        operation: Operation[..., Any],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        ends: bool,
    ) -> Any:
        call = Call(
            operation=operation.name,
            access=operation.access,
            arguments=arguments,
            keywords=keywords,
            ends=ends,
        )
        send(connection, call, max_bytes=max_bytes)
        answer = receive(connection, max_bytes=max_bytes)
        if not isinstance(answer, Answer) or answer.failed:
            raise OperationError(operation.name)
        return answer.value

    context = ComputeContext(
        job_id=job.job_id,
        tenant=job.tenant,
        owner=job.owner,
        attempt=job.attempt,
        idempotency_key=job.idempotency_key,
        operate=operate,
        report=partial(send, connection, max_bytes=max_bytes),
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
