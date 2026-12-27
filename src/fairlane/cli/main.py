"""The ``fairlane`` command: arguments, exit codes and error messages."""

import argparse
import asyncio
import os
import platform
import sys
from argparse import ArgumentParser, Namespace
from collections.abc import Sequence
from datetime import datetime
from importlib.metadata import version
from typing import Final

from fairlane._numbers import LARGEST_NUMBER
from fairlane.bootstrap.backends import BACKEND_DRIVERS, DRIVERS, parse_backend
from fairlane.bootstrap.stores import file_of
from fairlane.bootstrap.wakeups import check_namespace
from fairlane.cli import bridge_commands, capacity_command, commands
from fairlane.cli.output import as_json, writable
from fairlane.configuration.settings import (
    ADMIN_VARIABLES,
    AUTO,
    DATABASE_VARIABLE,
    DEFAULT_REDIS_NAMESPACE,
    DISABLED_VARIABLE,
    REDIS_NAMESPACE_VARIABLE,
    REDIS_VARIABLE,
)
from fairlane.domain.bridges.events import EventState
from fairlane.domain.jobs.entities import JobState, Resolution
from fairlane.domain.jobs.ports import LARGEST_PAGE
from fairlane.domain.jobs.retention import Retention
from fairlane.errors import (
    ConfigurationError,
    EventNotFoundError,
    FairlaneError,
    IdempotencyConflictError,
    InvalidJobError,
    InvalidTransitionError,
    JobNotFoundError,
    MessageNotFoundError,
    ScheduleConflictError,
    ScheduleNotFoundError,
    SchemaError,
    StaleJobError,
    StoreError,
    UnknownJobError,
)
from fairlane.sdk.client import Client
from fairlane.ui.live import Live

REGISTRY_HELP: Final = "where the job registry is, for example myapp.jobs:jobs"

EXIT_OK: Final = 0
EXIT_NOT_SUCCEEDED: Final = 1
EXIT_CONFIGURATION: Final = 2
EXIT_NOT_FOUND: Final = 3
EXIT_REFUSED: Final = 4
EXIT_DATABASE: Final = 5
EXIT_TIMED_OUT: Final = 6
EXIT_INTERRUPTED: Final = 130

GENERAL_OPTIONS: Final = {"--database", "--json"}
"""Options of every command, which stand before its name."""

ID_LENGTH: Final = 36
"""The admin page shows only the first characters of an id, which find no job."""

INTERRUPTED: Final = "Interrupted. What the command had done by then stays done."

_EXIT_CODES: Final[tuple[tuple[type[Exception], int], ...]] = (
    (TimeoutError, EXIT_TIMED_OUT),
    (JobNotFoundError, EXIT_NOT_FOUND),
    (ScheduleNotFoundError, EXIT_NOT_FOUND),
    (EventNotFoundError, EXIT_NOT_FOUND),
    (MessageNotFoundError, EXIT_NOT_FOUND),
    (StaleJobError, EXIT_REFUSED),
    (InvalidTransitionError, EXIT_REFUSED),
    (IdempotencyConflictError, EXIT_REFUSED),
    (ScheduleConflictError, EXIT_REFUSED),
    (StoreError, EXIT_DATABASE),
    (ConfigurationError, EXIT_CONFIGURATION),
    (InvalidJobError, EXIT_CONFIGURATION),
    (UnknownJobError, EXIT_CONFIGURATION),
)


def main(argv: Sequence[str] | None = None) -> int:
    """Run one command and return its exit code."""
    arguments = _parse(argv)
    if not {"jobs", "bridge"} & set(vars(arguments)):  # An application may set up its own log.
        commands.write_log()
    try:
        _require_text(arguments)
        answer = _run(arguments)
    except (FairlaneError, TimeoutError) as exc:
        return _report(exc, json=arguments.json)
    except KeyboardInterrupt:
        print(f"fairlane: {INTERRUPTED}", file=sys.stderr)
        return EXIT_INTERRUPTED
    printed = _print(as_json(answer.document) if arguments.json else answer.text)
    return EXIT_OK if answer.succeeded and printed else EXIT_NOT_SUCCEEDED


def _parse(argv: Sequence[str] | None) -> Namespace:
    parser = command_parser()
    arguments, unknown = parser.parse_known_args(argv)
    if unknown:
        problem = f"unrecognized arguments: {' '.join(unknown)}"
        if misplaced := GENERAL_OPTIONS & {each.partition("=")[0] for each in unknown}:
            problem += f". Write {' and '.join(sorted(misplaced))} before the command."
        parser.error(problem)
    return arguments


def _require_text(arguments: Namespace) -> None:
    """Refuse a name whose bytes are no UTF-8, as a terminal with another encoding sends them."""
    for name, value in vars(arguments).items():
        try:
            # The path of a database file may have any bytes.
            if isinstance(value, str) and name != "database":
                value.encode()
        except UnicodeEncodeError as exc:
            raise ConfigurationError(
                f"{name} is not valid UTF-8 text. Check the encoding of the terminal."
            ) from exc


def _print(text: str) -> bool:
    """Print an answer, and return whether all of it arrived that somebody wanted to read."""
    if sys.stdout is None:  # The command was started with its output closed.
        return True
    try:
        print(writable(text, sys.stdout.encoding), flush=True)
    except OSError as exc:
        # Python flushes once more when it ends, and would report the same problem then.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        if isinstance(exc, BrokenPipeError):  # The reader has left early, as ``head`` does.
            return True
        problem = f"The command is done, but its answer could not be written: {exc.strerror}."
        print(f"fairlane: {problem}", file=sys.stderr)
        return False
    return True


def _run(arguments: Namespace) -> commands.Answer:
    if arguments.command == "doctor":
        return _doctor(arguments.backend)
    if arguments.command == "capacity" and arguments.replay:
        if arguments.record:
            raise ConfigurationError("Give --record or --replay, not both.")
        return capacity_command.replay_capacity_command(arguments)
    if arguments.command == "schedules" and arguments.action == "preview":
        return commands.preview_schedule(arguments)
    return asyncio.run(_with_client(arguments))


async def _with_client(arguments: Namespace) -> commands.Answer:
    url = arguments.database or os.environ.get(DATABASE_VARIABLE)
    if not url:
        raise ConfigurationError(f"Name the database with --database or {DATABASE_VARIABLE}.")
    settings = commands.chosen_settings(arguments)
    redis_url = os.environ.get(REDIS_VARIABLE)
    namespace = os.environ.get(REDIS_NAMESPACE_VARIABLE, "")
    if not namespace.strip():  # An empty variable is not set.
        namespace = DEFAULT_REDIS_NAMESPACE
    check_namespace(namespace, named=REDIS_NAMESPACE_VARIABLE)
    async with Client.connect(
        url, settings=settings, redis_url=redis_url, redis_namespace=namespace
    ) as client:
        run: commands.Command = arguments.run
        try:
            return await run(client, arguments)
        except SchemaError as exc:
            # SQLite makes an empty file when a command starts in another folder than the app.
            if file := file_of(url):
                exc.add_note(f"The database is the file {file}. Name another one if it is wrong.")
            raise
        except JobNotFoundError as exc:
            if len(exc.job_id) < ID_LENGTH:
                exc.add_note(f"Give the whole id, which has {ID_LENGTH} characters.")
            raise


def _report(error: Exception, *, json: bool) -> int:
    message = str(error) or "The job did not settle in time. It is not affected."
    message = " ".join([message, *getattr(error, "__notes__", ())])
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
    for driver in DRIVERS:
        status = "installed" if driver.installed else f"missing, install fairlane[{driver.extra}]"
        lines.append(f"{driver.feature}: {status}")
    document = {
        "version": version("fairlane"),
        "python": platform.python_version(),
        "drivers": {driver.module: driver.installed for driver in DRIVERS},
    }
    return commands.Answer(document, "\n".join(lines))


def command_parser() -> ArgumentParser:
    """Describe every command and option."""
    parser = ArgumentParser(prog="fairlane", description="Operate a Fairlane job queue.")
    parser.add_argument("--version", action="version", version=f"fairlane {version('fairlane')}")
    parser.add_argument("--database", metavar="URL", help=f"defaults to {DATABASE_VARIABLE}")
    parser.add_argument("--json", action="store_true", help="print JSON for other programs")
    group = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    summary = "show the interpreter and the installed drivers"
    doctor = group.add_parser("doctor", help=summary, description=summary)
    doctor.add_argument("--backend", help="check one backend and fail when its driver is missing")

    _add_migrate(group)
    _add(group, "check", commands.check, "check that this release can work with the tables")
    _add_worker(group)
    _add_jobs(group)
    _add_schedules(group)
    _add(group, "workers", commands.list_workers, "list workers and their load")
    _add_bridge(group)
    _add_capacity(group)
    _add_cleanup(group)
    _add_delete_tenant(group)
    _add_ui(group)
    return parser


def _add(group: "Group", name: str, run: commands.Command, summary: str) -> ArgumentParser:
    command: ArgumentParser = group.add_parser(name, help=summary, description=summary)
    command.set_defaults(run=run)
    return command


def _add_migrate(group: "Group") -> None:
    migrate = _add(group, "migrate", commands.migrate, "create or upgrade the tables")
    guard = migrate.add_argument_group(
        "guard the rows of each tenant",
        "PostgreSQL only. It stays in force, and later runs need no option to keep it",
    )
    guard.add_argument(
        "--guard-user", metavar="USER", help="the database user who sees one tenant at a time"
    )
    guard.add_argument(
        "--guard-setting",
        metavar="NAME",
        help="the setting in which a transaction names its tenant, such as app.tenant",
    )
    guard.add_argument(
        "--unset-means-all",
        action="store_true",
        help="show every tenant while the setting is not set or empty, instead of nothing",
    )


def _add_worker(group: "Group") -> None:
    worker = _add(group, "worker", commands.work, "run jobs until stopped")
    worker.add_argument("jobs", metavar="MODULE:REGISTRY", help=REGISTRY_HELP)
    worker.add_argument(
        "--name", help="its own name, by default the host, the process and a random part"
    )
    room = worker.add_argument_group(
        "what may run at once", "a number of jobs, or CPU and memory. 50 jobs when nothing is set"
    )
    room.add_argument("--jobs-at-once", type=int, help="jobs that run at once, first in, first out")
    room.add_argument(
        "--cpu-millicores",
        type=_number_or_auto,
        metavar="NUMBER",
        help="thousandths of a CPU core for the jobs, or auto for all of the server",
    )
    room.add_argument(
        "--memory-mib",
        type=_number_or_auto,
        metavar="NUMBER",
        help="memory for the jobs in MiB, or auto for all of the server",
    )
    room.add_argument(
        "--pause-above-memory",
        metavar="PERCENT",
        help="start nothing new while more of the memory is really in use, such as 85%%",
    )
    room.add_argument(
        "--lanes", help="what lanes get, such as replies:10-60,emails or replies:20%%-100%%"
    )
    room.add_argument(
        "--compute-max", help="the most calculation jobs, such as 2 or 50%% of the CPU and memory"
    )


def _from_one(text: str) -> int:
    """Read a whole number from 1 that every database can compare with."""
    number = int(text)
    if not 1 <= number <= LARGEST_NUMBER:
        raise argparse.ArgumentTypeError(f"{text} is not a whole number from 1")
    return number


def _number_or_auto(text: str) -> int | str:
    return text if text == AUTO else int(text)


def _add_jobs(group: "Group") -> None:
    enqueue = _add(group, "enqueue", commands.enqueue, "submit one job")
    enqueue.add_argument("jobs", metavar="MODULE:REGISTRY", help=REGISTRY_HELP)
    enqueue.add_argument("kind", metavar="KIND", help="the name the job is registered under")
    enqueue.add_argument("payload", metavar="PAYLOAD", help="the payload as JSON")
    enqueue.add_argument(
        "--payload-version", type=int, default=1, help="the version of the payload's shape"
    )
    enqueue.add_argument(
        "--due-at",
        type=datetime.fromisoformat,
        metavar="TIME",
        help="the earliest start, for example 2030-01-31T08:00+00:00",
    )
    enqueue.add_argument("--priority", type=int, help="defaults to the priority of the kind")
    enqueue.add_argument("--ordering-key", help="run after earlier jobs with the same key")
    enqueue.add_argument("--idempotency-key", help="return the first job submitted with this key")
    enqueue.add_argument("--correlation-id", help="an id of yours to keep with the job")
    _tenant(enqueue)
    enqueue.add_argument("--owner", help="your id of the user it is started for")

    show = _job(group, "show", commands.show, "show a job and its history")
    show.add_argument(
        "--content",
        action="store_true",
        help="include the payload, the result and the messages of errors",
    )

    _job(group, "explain", commands.explain, "say why a job has not started")

    jobs = _add(group, "list", commands.list_jobs, "list jobs, newest first")
    jobs.add_argument(
        "--state",
        action="append",
        default=[],
        choices=list(JobState),
        help="only jobs in this state, may be repeated",
    )
    jobs.add_argument("--kind", help="only jobs of this kind")
    jobs.add_argument(
        "--error-code", metavar="CODE", help="only jobs whose latest error has exactly this code"
    )
    jobs.add_argument(
        "--before", type=_from_one, metavar="SEQUENCE", help="only jobs submitted before this one"
    )
    jobs.add_argument("--limit", type=int, default=50, help=f"at most {LARGEST_PAGE}")
    _scope(jobs, "the jobs")
    jobs.add_argument("--owner", help="only jobs that were started for this user")

    wait = _job(group, "wait", commands.wait, "wait until a job settles")
    wait.add_argument(
        "--timeout", type=float, metavar="SECONDS", help="how long to wait, for ever if left out"
    )

    _version(_actor(_job(group, "cancel", commands.cancel, "cancel a job")), required=False)
    _actor(_job(group, "run-now", commands.run_now, "run a job now whose time has not come"))
    _version(_actor(_job(group, "retry", commands.retry, "give a failed job new attempts")))
    resolve = _job(group, "resolve", commands.resolve, "say what happened to an uncertain job")
    resolve.add_argument("outcome", choices=list(Resolution), help="what happened or what to do")
    _version(_actor(resolve))


def _add_schedules(group: "Group") -> None:
    schedules = group.add_parser(
        "schedules", help="manage recurring jobs", description="manage recurring jobs"
    )
    actions = schedules.add_subparsers(dest="action", required=True, metavar="ACTION")
    schedules = _add(actions, "list", commands.list_schedules, "list schedules and next runs")
    _scope(schedules, "the schedules")
    for name, run, summary in (
        ("pause", commands.pause_schedule, "stop a schedule until it is resumed"),
        ("resume", commands.resume_schedule, "restart a schedule from now"),
        ("restore", commands.restore_schedule, "go back to the times the application gave"),
        ("run", commands.run_schedule, "run a schedule's job once, now"),
        ("delete", commands.delete_schedule, "end a schedule"),
    ):
        action = _add(actions, name, run, summary)
        action.add_argument("name", metavar="NAME", help="the name of the schedule")
        _tenant(action)
        if run is commands.run_schedule:
            _actor(action)
    change = _add(actions, "change", commands.change_schedule, "run a schedule at other times")
    change.add_argument("name", metavar="NAME", help="the name of the schedule")
    _rule(_tenant(change))
    add = _add(actions, "add", commands.add_schedule, "run a schedule's job at more times")
    add.add_argument("name", metavar="NAME", help="a new name")
    add.add_argument("--copy-of", required=True, metavar="SCHEDULE", help="whose job to run")
    _rule(_tenant(add))
    preview = actions.add_parser(
        "preview", help="show when a rule would run", description="show when a rule would run"
    )
    _rule(preview)
    preview.add_argument("--count", type=_from_one, default=5, help="how many runs to show")
    preview.set_defaults(run=None)


def _add_bridge(group: "Group") -> None:
    bridge = _add(group, "bridge", bridge_commands.carry, "connect brokers until stopped")
    bridge.add_argument(
        "bridge", metavar="MODULE:BRIDGE", help="the Bridge of your application, such as app:bridge"
    )

    summary = "see what brokers are told about jobs"
    events = group.add_parser("events", help=summary, description=summary)
    actions = events.add_subparsers(dest="action", required=True, metavar="ACTION")
    listed = _add(actions, "list", bridge_commands.list_events, "list events, newest first")
    listed.add_argument("--state", choices=list(EventState), help="only events in this state")
    _page(listed, "events")
    again = _add(actions, "send-again", bridge_commands.send_again, "send an event once more")
    again.add_argument("event", metavar="EVENT_ID", help="the id that the list shows")
    _tenant(again)

    summary = "handle messages that did not become a job"
    messages = group.add_parser("messages", help=summary, description=summary)
    actions = messages.add_subparsers(dest="action", required=True, metavar="ACTION")
    listed = _add(actions, "list", bridge_commands.list_messages, "list refused messages")
    listed.add_argument("--intake", help="only messages that this intake refused")
    listed.add_argument("--content", action="store_true", help="include the messages themselves")
    _page(listed, "messages")
    for name, run, summary in (
        ("try-again", bridge_commands.try_again, "let the intake look at a message again"),
        ("delete", bridge_commands.forget, "delete a message that nobody needs"),
    ):
        action = _add(actions, name, run, summary)
        action.add_argument("message", metavar="MESSAGE_ID", help="the id that the list shows")
        _tenant(action)


def _page(command: ArgumentParser, rows: str) -> None:
    command.add_argument(
        "--before", type=_from_one, metavar="SEQUENCE", help=f"only {rows} stored before this one"
    )
    command.add_argument("--limit", type=int, default=50, help=f"at most {LARGEST_PAGE}")
    _scope(command, f"the {rows}")


def _rule(command: ArgumentParser) -> None:
    command.add_argument("rule", metavar="RULE", help="for example '30 8 * * MON-FRI'")
    command.add_argument("zone", metavar="ZONE", help="for example Europe/London")


def _add_capacity(group: "Group") -> None:
    summary = "report observed demand and a size for a worker"
    command = _add(group, "capacity", capacity_command.capacity, summary)
    command.add_argument(
        "--hours", type=float, default=1.0, help="how far back to read ended attempts"
    )
    command.add_argument("--record", metavar="FILE", help="write the observed sums to this file")
    command.add_argument(
        "--replay", metavar="FILE", help="answer from a record file, without the database"
    )
    command.add_argument("--jobs-at-once", type=int, help="try this many jobs at once")
    command.add_argument("--cpu-millicores", type=int, help="try this CPU, with --memory-mib")
    command.add_argument("--memory-mib", type=int, help="try this memory, with --cpu-millicores")


def _add_cleanup(group: "Group") -> None:
    defaults = Retention()
    cleanup = _add(group, "cleanup", commands.clean_up, "count or delete expired rows")
    cleanup.add_argument("--delete", action="store_true", help="delete instead of counting")
    for name, rows in (
        ("succeeded", "succeeded jobs"),
        ("failed", "failed and cancelled jobs"),
        ("history", "history entries"),
        ("key", "idempotency keys"),
        ("event", "events that a broker has"),
        ("refused", "refused messages and events that a broker did not take"),
    ):
        cleanup.add_argument(
            f"--{name}-days",
            type=float,
            default=getattr(defaults, f"{name}_days"),
            metavar="DAYS",
            help=f"keep {rows} this long",
        )
    _scope(cleanup, "the rows")


def _add_delete_tenant(group: "Group") -> None:
    summary = "count or delete everything of one tenant"
    command = _add(group, "delete-tenant", commands.delete_tenant, summary)
    command.add_argument("tenant", metavar="TENANT", help="the company or workspace")
    command.add_argument(
        "--delete", action="store_true", help="delete instead of counting, which is final"
    )
    command.add_argument(
        "--confirm", metavar="TENANT", help="the tenant's name again, instead of typing it"
    )
    command.add_argument("--actor", help="who does this, needed to delete")
    command.add_argument("--reason", help="why, for the history of the jobs that still run")


def _add_ui(group: "Group") -> None:
    summary = "show the jobs in a browser until stopped"
    page = _add(group, "ui", commands.serve_ui, summary)
    name, password = ADMIN_VARIABLES
    page.description = (
        f"{summary}. Set a password in {password}, and a name in {name} if it is not to be "
        f"{commands.DEFAULT_USER}. Name what nobody may do in {DISABLED_VARIABLE}, for "
        "example change_schedule,add_schedule."
    )
    page.add_argument(
        "--host", default="127.0.0.1", help="the address to listen on, 0.0.0.0 for every one"
    )
    page.add_argument("--port", type=int, default=8000, help="the port to listen on")
    page.add_argument(
        "--hide-data",
        action="store_true",
        help="never send a job's payload, result, kept error messages or handler texts",
    )
    page.add_argument(
        "--live",
        choices=list(Live),
        default=Live.POLL,
        help="how an open page learns of changes: the server tells it, it asks, or neither",
    )


def _job(group: "Group", name: str, run: commands.Command, summary: str) -> ArgumentParser:
    command = _add(group, name, run, summary)
    command.add_argument("job", metavar="JOB_ID", help="the id that the submission returned")
    return _tenant(command)


def _tenant(command: ArgumentParser) -> ArgumentParser:
    command.add_argument(
        "--tenant", help="the company or workspace it belongs to, if it belongs to one"
    )
    return command


def _scope(command: ArgumentParser, rows: str) -> None:
    """Add the choice between one tenant, no tenant and every tenant."""
    scope = command.add_mutually_exclusive_group()
    scope.add_argument("--tenant", help=f"{rows} of this tenant, or those without one if left out")
    scope.add_argument("--all-tenants", action="store_true", help=f"{rows} of every tenant")


def _actor(command: ArgumentParser) -> ArgumentParser:
    command.add_argument("--actor", required=True, help="who does this, for the job's history")
    command.add_argument("--reason", help="why, for the job's history")
    return command


def _version(command: ArgumentParser, *, required: bool = True) -> ArgumentParser:
    command.add_argument(
        "--generation",
        type=int,
        required=required,
        help="the generation 'show' printed, so that a job that changed since is left alone",
    )
    return command


type Group = argparse._SubParsersAction[ArgumentParser]
