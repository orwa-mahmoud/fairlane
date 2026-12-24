"""The child process that runs compute handlers."""

import json
import os
import signal
import sys
import threading
import traceback
from collections.abc import Mapping, Sequence
from functools import partial
from importlib import import_module
from multiprocessing import parent_process
from multiprocessing.connection import wait
from typing import Any, Final

from fairlane.domain.jobs.context import ComputeContext
from fairlane.domain.jobs.failures import describe
from fairlane.domain.jobs.operations import Operation, require_registered
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import (
    ConfigurationError,
    JobFailedError,
    OperationError,
    UncertainOutcomeError,
)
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

STOP_SIGNALS: Final = (signal.SIGINT, signal.SIGTERM)
"""They reach a child too when its whole service or terminal is told to stop."""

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
    # A terminal sends these to every process. The worker decides when a child stops.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    if sys.platform == "win32":
        signal.signal(signal.SIGBREAK, signal.SIG_IGN)
    else:
        # A service manager may send this to every process too. A program that the handler starts
        # would inherit an ignored signal, so it is caught, and a fork gets the usual effect back.
        signal.signal(signal.SIGTERM, lambda *_: None)
        os.register_at_fork(after_in_child=partial(signal.signal, signal.SIGTERM, signal.SIG_DFL))
        signal.pthread_sigmask(signal.SIG_UNBLOCK, STOP_SIGNALS)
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


def _run(connection: Pipe, definition: JobDefinition[Any, Any], job: Run, max_bytes: int) -> Done:
    def operate(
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
        send(connection, call, max_bytes=max_bytes)
        answer = receive(connection, max_bytes=max_bytes)
        if not isinstance(answer, Answer):
            raise OperationError(operation.name)
        if answer.uncertain is not None:
            raise UncertainOutcomeError(answer.uncertain)
        if answer.refusal is not None:
            raise JobFailedError(**answer.refusal)
        if answer.failed:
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
    except (Exception, SystemExit) as exc:
        trace = _end_of(traceback.format_exc(), max_bytes)
        return Done(failure=describe(exc), traceback=trace)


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
