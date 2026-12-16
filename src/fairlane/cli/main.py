"""The ``fairlane`` command: arguments, exit codes and error messages."""

import argparse
import asyncio
import logging
import os
import platform
import sys
from argparse import ArgumentParser, Namespace
from collections.abc import Sequence
from datetime import datetime
from importlib.metadata import version
from typing import Final

from fairlane.bootstrap.backends import BACKEND_DRIVERS, REDIS_DRIVER, parse_backend
from fairlane.cli import commands
from fairlane.cli.output import as_json
from fairlane.domain.jobs.entities import JobState, Lane, Resolution
from fairlane.domain.jobs.ports import LARGEST_PAGE
from fairlane.domain.jobs.retention import Retention
from fairlane.errors import (
    ConfigurationError,
    FairlaneError,
    IdempotencyConflictError,
    InvalidJobError,
    InvalidTransitionError,
    JobNotFoundError,
    ScheduleNotFoundError,
    StaleJobError,
    StoreError,
    UnknownJobError,
)
from fairlane.sdk.client import Client
from fairlane.sdk.worker import DEFAULT_LIMIT

DATABASE_VARIABLE: Final = "FAIRLANE_DATABASE_URL"
REDIS_VARIABLE: Final = "FAIRLANE_REDIS_URL"

EXIT_OK: Final = 0
EXIT_NOT_SUCCEEDED: Final = 1
EXIT_CONFIGURATION: Final = 2
EXIT_NOT_FOUND: Final = 3
EXIT_REFUSED: Final = 4
EXIT_DATABASE: Final = 5
EXIT_TIMED_OUT: Final = 6

_EXIT_CODES: Final[tuple[tuple[type[Exception], int], ...]] = (
    (TimeoutError, EXIT_TIMED_OUT),
    (JobNotFoundError, EXIT_NOT_FOUND),
    (ScheduleNotFoundError, EXIT_NOT_FOUND),
    (StaleJobError, EXIT_REFUSED),
    (InvalidTransitionError, EXIT_REFUSED),
    (IdempotencyConflictError, EXIT_REFUSED),
    (StoreError, EXIT_DATABASE),
    (ConfigurationError, EXIT_CONFIGURATION),
    (InvalidJobError, EXIT_CONFIGURATION),
    (UnknownJobError, EXIT_CONFIGURATION),
)


def main(argv: Sequence[str] | None = None) -> int:
    """Run one command and return its exit code."""
    arguments = _parser().parse_args(argv)
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        answer = _run(arguments)
    except (FairlaneError, TimeoutError) as exc:
        return _report(exc, json=arguments.json)
    print(as_json(answer.document) if arguments.json else answer.text)
    return EXIT_OK if answer.succeeded else EXIT_NOT_SUCCEEDED


def _run(arguments: Namespace) -> commands.Answer:
    if arguments.command == "doctor":
        return _doctor(arguments.backend)
    if arguments.run is None:
        return commands.preview_schedule(arguments)
    return asyncio.run(_with_client(arguments))


async def _with_client(arguments: Namespace) -> commands.Answer:
    url = arguments.database or os.environ.get(DATABASE_VARIABLE)
    if not url:
        raise ConfigurationError(f"Name the database with --database or {DATABASE_VARIABLE}.")
    async with Client.connect(url, redis_url=os.environ.get(REDIS_VARIABLE)) as client:
        run: commands.Command = arguments.run
        return await run(client, arguments)


def _report(error: Exception, *, json: bool) -> int:
    message = str(error) or "The job did not settle in time. It is not affected."
    kind = type(error).__name__
    text = as_json({"error": {"type": kind, "message": message}}) if json else message
    print(text if json else f"fairlane: {text}", file=sys.stderr)
    for wanted, code in _EXIT_CODES:
        if isinstance(error, wanted):
            return code
    return EXIT_NOT_SUCCEEDED


def _doctor(backend: str | None) -> commands.Answer:
    if backend is not None:
        driver = BACKEND_DRIVERS[parse_backend(backend)]
        driver.load()
        text = f"{driver.feature}: driver {driver.module} is installed"
        return commands.Answer({"backend": backend, "installed": True}, text)
    lines = [f"fairlane {version('fairlane')}", f"python {platform.python_version()}"]
    drivers = (*BACKEND_DRIVERS.values(), REDIS_DRIVER)
    for driver in drivers:
        status = "installed" if driver.installed else f"missing, install fairlane[{driver.extra}]"
        lines.append(f"{driver.feature}: {status}")
    document = {
        "version": version("fairlane"),
        "python": platform.python_version(),
        "drivers": {driver.module: driver.installed for driver in drivers},
    }
    return commands.Answer(document, "\n".join(lines))


def _parser() -> ArgumentParser:
    parser = ArgumentParser(prog="fairlane", description="Operate a Fairlane job queue.")
    parser.add_argument("--version", action="version", version=f"fairlane {version('fairlane')}")
    parser.add_argument("--database", metavar="URL", help=f"defaults to {DATABASE_VARIABLE}")
    parser.add_argument("--json", action="store_true", help="print JSON for other programs")
    group = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    doctor = group.add_parser("doctor", help="show the interpreter and the installed drivers")
    doctor.add_argument("--backend", help="check one backend and fail when its driver is missing")

    _add(group, "migrate", commands.migrate, "create or upgrade the tables")
    _add(group, "check", commands.check, "check that the tables match this release")
    _add_worker(group)
    _add_jobs(group)
    _add_schedules(group)
    _add(group, "workers", commands.list_workers, "list workers and their load")
    _add_cleanup(group)
    return parser


def _add(group: "Group", name: str, run: commands.Command, summary: str) -> ArgumentParser:
    command: ArgumentParser = group.add_parser(name, help=summary, description=summary)
    command.set_defaults(run=run)
    return command


def _add_worker(group: "Group") -> None:
    worker = _add(group, "worker", commands.work, "run jobs until stopped")
    worker.add_argument("jobs", metavar="MODULE:REGISTRY", help="for example myapp.jobs:jobs")
    worker.add_argument("--role", default="shared", choices=["shared", *Lane])
    worker.add_argument("--name", help="defaults to the host, the process and a random part")
    limits = worker.add_argument_group("limits", "set these to what the container may use")
    limits.add_argument("--cpu-millicores", type=int, default=DEFAULT_LIMIT.cpu_millicores)
    limits.add_argument("--memory-mib", type=int, default=DEFAULT_LIMIT.memory_mib)
    limits.add_argument("--tasks", type=int, default=DEFAULT_LIMIT.tasks)
    limits.add_argument("--processes", type=int, default=DEFAULT_LIMIT.processes)


def _add_jobs(group: "Group") -> None:
    enqueue = _add(group, "enqueue", commands.enqueue, "submit one job")
    enqueue.add_argument("jobs", metavar="MODULE:REGISTRY")
    enqueue.add_argument("kind")
    enqueue.add_argument("payload", help="the payload as JSON")
    enqueue.add_argument("--payload-version", type=int, default=1)
    enqueue.add_argument("--due-at", type=datetime.fromisoformat, metavar="TIME")
    enqueue.add_argument("--priority", type=int)
    enqueue.add_argument("--ordering-key")
    enqueue.add_argument("--idempotency-key")
    enqueue.add_argument("--correlation-id")
    _tenant(enqueue)

    show = _job(group, "show", commands.show, "show a job and its history")
    show.add_argument("--content", action="store_true", help="include the payload and the result")

    _job(group, "explain", commands.explain, "say why a job has not started")

    jobs = _add(group, "list", commands.list_jobs, "list jobs, newest first")
    jobs.add_argument("--state", action="append", default=[], choices=list(JobState))
    jobs.add_argument("--kind")
    jobs.add_argument("--before", type=int, metavar="SEQUENCE", help="read the next page")
    jobs.add_argument("--limit", type=int, default=50, help=f"at most {LARGEST_PAGE}")
    _tenant(jobs)

    wait = _job(group, "wait", commands.wait, "wait until a job settles")
    wait.add_argument("--timeout", type=float, metavar="SECONDS")

    _actor(_job(group, "cancel", commands.cancel, "cancel a job"))
    _version(_actor(_job(group, "retry", commands.retry, "give a failed job new attempts")))
    resolve = _job(group, "resolve", commands.resolve, "say what happened to an uncertain job")
    resolve.add_argument("outcome", choices=list(Resolution))
    _version(_actor(resolve))


def _add_schedules(group: "Group") -> None:
    schedules = group.add_parser("schedules", help="manage recurring jobs")
    actions = schedules.add_subparsers(dest="action", required=True, metavar="ACTION")
    _tenant(_add(actions, "list", commands.list_schedules, "list schedules and next runs"))
    for name, run, summary in (
        ("pause", commands.pause_schedule, "stop a schedule until it is resumed"),
        ("resume", commands.resume_schedule, "restart a schedule from now"),
        ("delete", commands.delete_schedule, "end a schedule"),
    ):
        action = _add(actions, name, run, summary)
        action.add_argument("name")
        _tenant(action)
    preview = actions.add_parser("preview", help="show when a rule would run")
    preview.add_argument("rule", help="for example '30 8 * * MON-FRI'")
    preview.add_argument("zone", help="for example Europe/London")
    preview.add_argument("--count", type=int, default=5)
    preview.set_defaults(run=None)


def _add_cleanup(group: "Group") -> None:
    defaults = Retention()
    cleanup = _add(group, "cleanup", commands.clean_up, "count or delete expired rows")
    cleanup.add_argument("--delete", action="store_true", help="delete instead of counting")
    for name in ("succeeded", "failed", "history", "key"):
        default = getattr(defaults, f"{name}_days")
        cleanup.add_argument(f"--{name}-days", type=float, default=default, metavar="DAYS")
    scope = cleanup.add_mutually_exclusive_group(required=True)
    scope.add_argument("--tenant")
    scope.add_argument("--all-tenants", action="store_true")


def _job(group: "Group", name: str, run: commands.Command, summary: str) -> ArgumentParser:
    command = _add(group, name, run, summary)
    command.add_argument("job", metavar="JOB_ID")
    return _tenant(command)


def _tenant(command: ArgumentParser) -> ArgumentParser:
    command.add_argument("--tenant", required=True)
    return command


def _actor(command: ArgumentParser) -> ArgumentParser:
    command.add_argument("--actor", required=True, help="who does this, for the job's history")
    command.add_argument("--reason")
    return command


def _version(command: ArgumentParser) -> ArgumentParser:
    command.add_argument(
        "--generation",
        type=int,
        required=True,
        help="the generation 'show' printed, so that a job that changed since is left alone",
    )
    return command


type Group = argparse._SubParsersAction[ArgumentParser]
