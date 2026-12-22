"""The child process that runs compute handlers."""

import os
import signal
import sys
import threading
import traceback
from collections.abc import Mapping, Sequence
from importlib import import_module
from multiprocessing import parent_process
from multiprocessing.connection import Connection, wait
from pathlib import Path
from typing import Any

if sys.platform != "win32":
    import resource

from fairlane.domain.jobs.context import ComputeContext
from fairlane.domain.jobs.failures import describe
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.registration import JobDefinition
from fairlane.errors import ConfigurationError, OperationError
from fairlane.infrastructure.execution.messages import Answer, Call, Done, Run, receive, send

type HandlerPath = tuple[str, str]
"""The module and the name under which a job is defined in it."""

KIBIBYTE = 1024
MEBIBYTE = 1024 * KIBIBYTE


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


def serve(
    connection: Connection, paths: Mapping[tuple[str, int], HandlerPath], max_bytes: int
) -> None:
    """Run jobs one after another until the worker closes the connection."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # The worker decides when a child stops.
    threading.Thread(target=_exit_with_parent, daemon=True).start()
    definitions = {key: locate(path) for key, path in paths.items()}
    started_at_mib = _peak_mib()
    while True:
        try:
            message = receive(connection, max_bytes=max_bytes)
        except EOFError:
            return
        if not isinstance(message, Run):
            raise TypeError(f"Expected a job, got {type(message).__name__}.")
        done = _run(connection, definitions[message.kind, message.version], message, max_bytes)
        grown = max(0, _peak_mib() - started_at_mib)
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


def _run(
    connection: Connection, definition: JobDefinition[Any, Any], job: Run, max_bytes: int
) -> Done:
    def operate(
        operation: Operation[..., Any], arguments: Sequence[object], keywords: Mapping[str, object]
    ) -> Any:
        call = Call(
            operation=operation.name,
            access=operation.access,
            arguments=arguments,
            keywords=keywords,
        )
        send(connection, call, max_bytes=max_bytes)
        answer = receive(connection, max_bytes=max_bytes)
        if not isinstance(answer, Answer) or answer.failed:
            raise OperationError(operation.name)
        return answer.value

    context = ComputeContext(
        job_id=job.job_id, tenant=job.tenant, attempt=job.attempt, operate=operate
    )
    try:
        payload = definition.payloads.decode(job.payload)
        value = definition.compute_handler(context, payload)
        return Done(result=definition.results.encode(value, max_bytes=max_bytes))
    except Exception as exc:
        trace = traceback.format_exc()[-max_bytes:]
        return Done(failure=describe(exc), traceback=trace)


def _exit_with_parent() -> None:
    """End a busy child whose worker died, so it cannot run on unattended."""
    parent = parent_process()
    if parent is not None:
        wait([parent.sentinel])
        os._exit(1)


def _peak_mib() -> int:
    """Measure this process alone. On Linux, getrusage includes the peak of the worker."""
    if sys.platform == "win32":
        return 0
    if sys.platform == "linux":
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) // KIBIBYTE
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak // MEBIBYTE if sys.platform == "darwin" else peak // KIBIBYTE
