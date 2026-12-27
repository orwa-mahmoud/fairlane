"""What each command does, through the same client an application uses."""

import asyncio
import json
import logging
import os
import signal
import sys
from argparse import Namespace
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Final

from fairlane.cli import output
from fairlane.configuration.settings import ADMIN_VARIABLES, DISABLED_VARIABLE, Settings
from fairlane.domain.jobs.entities import ALL, All, Job, JobState, Resolution
from fairlane.domain.jobs.registration import JobRegistry
from fairlane.domain.jobs.retention import Retention, TenantDeletion
from fairlane.domain.schedules.entities import StoredSchedule
from fairlane.domain.schedules.recurrence import Recurrence, preview
from fairlane.domain.tenant_guard import TenantGuard
from fairlane.errors import ConfigurationError, JobNotFoundError, StaleJobError
from fairlane.sdk.capacity import advise_demand, demand_document, replay_capacity
from fairlane.sdk.client import Client
from fairlane.sdk.documents import (
    capacity_document,
    data_document,
    explanation_document,
    history_document,
    job_document,
    schedule_document,
    worker_document,
)
from fairlane.sdk.worker import Worker
from fairlane.ui.alone import Admin, address_of, open_socket, protected_page, web_server
from fairlane.ui.live import Live

DEFAULT_USER: Final = "admin"

JOB_COLUMNS = ("id", "kind", "state", "lane", "attempts", "due_at", "error_code", "error")
SCHEDULE_COLUMNS = ("name", "kind", "rule", "zone", "paused", "next_run_at")


@dataclass(frozen=True, slots=True)
class Answer:
    """A command's result as a document and as text."""

    document: object
    text: str
    succeeded: bool = True


WORKER_SETTINGS = (
    "jobs_at_once",
    "cpu_millicores",
    "memory_mib",
    "pause_above_memory",
    "lanes",
    "compute_max",
)
"""The settings that the worker command takes as options, which win over the environment."""


def chosen_settings(arguments: Namespace) -> Settings:
    """Read the settings from the environment and the options that the command was given."""
    given = {name: getattr(arguments, name, None) for name in WORKER_SETTINGS}
    return Settings.load(**{name: value for name, value in given.items() if value is not None})


type Command = Callable[[Client, Namespace], Awaitable[Answer]]


async def migrate(client: Client, arguments: Namespace) -> Answer:
    user, setting = arguments.guard_user, arguments.guard_setting
    if user is None and setting is None and not arguments.unset_means_all:
        await client.migrate()
        return Answer({"migrated": True}, "The tables are up to date.")
    if user is None or setting is None:
        raise ConfigurationError("Give --guard-user and --guard-setting together.")
    guard = TenantGuard(user=user, setting=setting, unset_means_all=arguments.unset_means_all)
    await client.migrate(guard=guard)
    text = f"The tables are up to date, and {user} sees the tenant that {setting} names."
    return Answer({"migrated": True, "guard": asdict(guard)}, text)


async def check(client: Client, _: Namespace) -> Answer:
    await client.check_schema()
    return Answer({"schema": "current"}, "This release can work with the tables.")


async def work(client: Client, arguments: Namespace) -> Answer:
    """Run a worker until the process is told to stop."""
    worker = Worker(client, load_named(arguments.jobs, JobRegistry), name=arguments.name)
    running = asyncio.create_task(worker.run())

    def stop() -> None:
        """Drain on the first signal and stop at once on the second."""
        if worker.stopping:
            running.cancel()
        worker.stop()

    on_stop_signal(stop)
    room, lanes = output.room_text(worker.capacity), output.lanes_text(worker.capacity)
    print(f"Worker {worker.name} is running: {room}, lanes {lanes}.", file=sys.stderr, flush=True)
    await asyncio.wait([running])
    if not running.cancelled():
        running.result()
    return Answer({"worker": worker.name, "stopped": True}, f"Worker {worker.name} stopped.")


async def serve_ui(client: Client, arguments: Namespace) -> Answer:
    """Serve the admin page until the process is told to stop."""
    name, password = (os.environ.get(variable) for variable in ADMIN_VARIABLES)
    if not password:
        raise ConfigurationError(f"Set a password for the admin page in {ADMIN_VARIABLES[1]}.")
    admin = Admin(name=name or DEFAULT_USER, password=password, sees_data=not arguments.hide_data)
    names = (name.strip() for name in os.environ.get(DISABLED_VARIABLE, "").split(","))
    disabled = [name for name in names if name]
    page = protected_page(client, admin, disabled=disabled, live=Live(arguments.live))
    server = web_server(page)
    await client.check_schema()
    listening = open_socket(arguments.host, arguments.port)

    def stop() -> None:
        """End open requests on the first signal and leave them on the second."""
        server.force_exit = server.should_exit
        server.should_exit = True
        client.watch.end()  # The open pages would otherwise hold their connections.

    on_stop_signal(stop)
    address = address_of(arguments.host, listening)
    print(f"The admin page is at {address}", file=sys.stderr, flush=True)
    await server.serve(sockets=[listening])
    return Answer({"address": address, "stopped": True}, "The admin page stopped.")


def on_stop_signal(stop: Callable[[], None]) -> None:
    """Call ``stop`` for each signal that asks this process to end."""
    loop = asyncio.get_running_loop()
    if sys.platform == "win32":

        def pass_on(*_: object) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(stop)

        # Windows never delivers SIGTERM, and Ctrl+Break arrives as SIGBREAK.
        for number in (signal.SIGINT, signal.SIGBREAK):
            signal.signal(number, pass_on)
    else:
        for number in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(number, stop)


async def enqueue(client: Client, arguments: Namespace) -> Answer:
    registry = load_named(arguments.jobs, JobRegistry)
    kind = registry.kind(arguments.kind, arguments.payload_version)
    submitted = await client.enqueue(
        kind,
        kind.payloads.decode(arguments.payload),
        tenant=arguments.tenant,
        owner=arguments.owner,
        due_at=arguments.due_at,
        priority=arguments.priority,
        ordering_key=arguments.ordering_key,
        idempotency_key=arguments.idempotency_key,
        correlation_id=arguments.correlation_id,
    )
    word = "Already submitted as" if submitted.replayed else "Submitted"
    return Answer(asdict(submitted), f"{word} {submitted.job_id}.")


async def show(client: Client, arguments: Namespace) -> Answer:
    job = await _job(client, arguments)
    history = await client.history(job.id, tenant=arguments.tenant)
    document = job_document(job)
    if arguments.content:
        document = {**document, **data_document(job, history)}
    entries = [history_document(entry) for entry in history]
    text = output.details({**document, "error_messages": None})
    if entries:
        columns = ("at", "event", "attempt", "actor", "note")
        text += "\n\n" + output.table(entries, columns)
    for failed in document.get("error_messages", ()):
        text += f"\n\nError message of attempt {failed['attempt']}:\n{failed['message']}"
    return Answer({**document, "history": entries}, text)


async def explain(client: Client, arguments: Namespace) -> Answer:
    explanation = await client.explain(arguments.job, tenant=arguments.tenant)
    document = explanation_document(explanation)
    return Answer(document, output.details(document))


async def list_jobs(client: Client, arguments: Namespace) -> Answer:
    jobs = await client.jobs(
        tenant=scope_of(arguments),
        owner=arguments.owner,
        states=[JobState(state) for state in arguments.state],
        kind=arguments.kind,
        error_code=arguments.error_code,
        before=arguments.before,
        limit=arguments.limit,
    )
    documents = [job_document(job) for job in jobs]
    more = jobs[-1].sequence if len(jobs) == arguments.limit else None
    shown = [
        {**document, "state": "worker lost"} if document["worker_lost_at"] else document
        for document in documents
    ]
    text = output.table(shown, columns_for(arguments, JOB_COLUMNS))
    if more is not None:
        text += f"\n\nMore: --before {more}"
    if not jobs:
        text += left_out(arguments)
    return Answer({"jobs": documents, "next_before": more}, text)


async def wait(client: Client, arguments: Namespace) -> Answer:
    job = await client.wait(
        arguments.job, tenant=arguments.tenant, timeout_seconds=arguments.timeout
    )
    return _settled(job, succeeded=job.state is JobState.SUCCEEDED)


async def cancel(client: Client, arguments: Namespace) -> Answer:
    job = await client.cancel(
        arguments.job,
        tenant=arguments.tenant,
        generation=arguments.generation,
        actor=arguments.actor,
        reason=arguments.reason,
    )
    return _settled(job)


async def run_now(client: Client, arguments: Namespace) -> Answer:
    answer = await client.run_now(
        arguments.job, tenant=arguments.tenant, actor=arguments.actor, reason=arguments.reason
    )
    return Answer({**job_document(answer.job), "changed": answer.changed}, answer.summary)


async def retry(client: Client, arguments: Namespace) -> Answer:
    job = await _expected(client, arguments)
    return _settled(await client.retry(job, actor=arguments.actor, reason=arguments.reason))


async def resolve(client: Client, arguments: Namespace) -> Answer:
    job = await _expected(client, arguments)
    resolution = Resolution(arguments.outcome)
    resolved = await client.resolve(job, resolution, actor=arguments.actor, reason=arguments.reason)
    return _settled(resolved)


async def list_schedules(client: Client, arguments: Namespace) -> Answer:
    stored = await client.schedules(tenant=scope_of(arguments))
    documents = [schedule_document(schedule) for schedule in stored]
    text = output.table(documents, columns_for(arguments, SCHEDULE_COLUMNS))
    if not stored:
        text += left_out(arguments)
    return Answer({"schedules": documents}, text)


async def pause_schedule(client: Client, arguments: Namespace) -> Answer:
    stored = await client.pause_schedule(arguments.name, tenant=arguments.tenant)
    return Answer(schedule_document(stored), f"Paused {arguments.name}.")


async def resume_schedule(client: Client, arguments: Namespace) -> Answer:
    stored = await client.resume_schedule(arguments.name, tenant=arguments.tenant)
    return _scheduled("Resumed", stored)


async def change_schedule(client: Client, arguments: Namespace) -> Answer:
    stored = await client.change_schedule(
        arguments.name, tenant=arguments.tenant, rule=arguments.rule, zone=arguments.zone
    )
    return _scheduled("Changed", stored)


async def restore_schedule(client: Client, arguments: Namespace) -> Answer:
    stored = await client.restore_schedule(arguments.name, tenant=arguments.tenant)
    return _scheduled("Restored", stored)


async def add_schedule(client: Client, arguments: Namespace) -> Answer:
    stored = await client.add_schedule(
        arguments.name,
        copy_of=arguments.copy_of,
        tenant=arguments.tenant,
        rule=arguments.rule,
        zone=arguments.zone,
    )
    return _scheduled("Added", stored)


def _scheduled(done: str, stored: StoredSchedule) -> Answer:
    """Say what was done with a schedule and when it runs next."""
    document = schedule_document(stored)
    then = "It is paused" if document["paused"] else f"Next run: {document['next_run_at']}"
    return Answer(document, f"{done} {document['name']}. {then}.")


async def run_schedule(client: Client, arguments: Namespace) -> Answer:
    submitted = await client.run_schedule(
        arguments.name, tenant=arguments.tenant, actor=arguments.actor, reason=arguments.reason
    )
    return Answer({"job_id": submitted.job_id}, f"Submitted job {submitted.job_id}.")


async def delete_schedule(client: Client, arguments: Namespace) -> Answer:
    await client.delete_schedule(arguments.name, tenant=arguments.tenant)
    return Answer({"deleted": arguments.name}, f"Deleted {arguments.name}.")


async def capacity(client: Client, arguments: Namespace) -> Answer:
    """Report observed demand and a size for a worker. Nothing is changed."""
    demand = await client.demand(window_seconds=arguments.hours * 3600)
    if arguments.record is not None:
        _write_record(Path(arguments.record), demand_document(demand))
    report = advise_demand(
        demand,
        jobs_at_once=arguments.jobs_at_once,
        cpu_millicores=arguments.cpu_millicores,
        memory_mib=arguments.memory_mib,
    )
    return Answer(capacity_document(report), output.capacity_text(report))


def replay_capacity_command(arguments: Namespace) -> Answer:
    """Advise from a record file. This needs no database."""
    report = replay_capacity(
        _read_record(Path(arguments.replay)),
        jobs_at_once=arguments.jobs_at_once,
        cpu_millicores=arguments.cpu_millicores,
        memory_mib=arguments.memory_mib,
    )
    return Answer(capacity_document(report), output.capacity_text(report))


def _write_record(path: Path, document: object) -> None:
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")


def _read_record(path: Path) -> dict[str, object]:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigurationError(
            f"Cannot read the capacity record {path.name}. Give a file that --record wrote."
        ) from exc
    if not isinstance(document, dict):
        raise ConfigurationError(
            "That file is not a capacity record of this release. Write one with --record."
        )
    return document


async def list_workers(client: Client, _: Namespace) -> Answer:
    workers = await client.workers()
    documents = [worker_document(worker) for worker in workers]
    rows = [
        {
            **document,
            "load": output.load_text(worker.report),
            "lanes": output.lanes_text(worker.report.capacity),
        }
        for document, worker in zip(documents, workers, strict=True)
    ]
    columns = ("name", "mode", "health", "running", "load", "lanes", "seen_at")
    return Answer({"workers": documents}, output.table(rows, columns))


async def clean_up(client: Client, arguments: Namespace) -> Answer:
    retention = Retention(
        succeeded_days=arguments.succeeded_days,
        failed_days=arguments.failed_days,
        history_days=arguments.history_days,
        key_days=arguments.key_days,
        event_days=arguments.event_days,
        refused_days=arguments.refused_days,
    )
    act = client.clean_up if arguments.delete else client.preview_cleanup
    counts = asdict(await act(retention, tenant=scope_of(arguments)))
    lead = "Deleted" if arguments.delete else "Would delete (repeat with --delete)"
    text = f"{lead}: " + ", ".join(f"{count} {name}" for name, count in counts.items())
    if not any(counts.values()):
        text += left_out(arguments)
    return Answer({**counts, "deleted": arguments.delete}, text)


async def delete_tenant(client: Client, arguments: Namespace) -> Answer:
    """Count a tenant's rows, or delete them once the operator has given its name twice."""
    tenant: str = arguments.tenant
    found = await client.preview_tenant_deletion(tenant)
    if not arguments.delete:
        text = f"Would delete (repeat with --delete): {_tenant_counts(found)}."
        if found.left:
            text += f"\n{found.left} running jobs would be asked to stop first."
        return Answer({**asdict(found), "deleted": False}, text)
    if arguments.actor is None:
        raise ConfigurationError("Say who deletes the tenant with --actor.")
    again = arguments.confirm
    if again is None:
        again = _typed_line(
            f"This deletes {_tenant_counts(found)} of {tenant}, and cannot be undone.\n"
            "Type the name of the tenant again: "
        )
    if again != tenant:
        raise ConfigurationError(
            "Nothing was deleted, because the name was not repeated exactly. Type it when asked, "
            "or give it with --confirm."
        )
    gone = await client.delete_tenant(tenant, actor=arguments.actor, reason=arguments.reason)
    text = f"Deleted: {_tenant_counts(gone)}."
    if gone.left:
        text += (
            f"\n{gone.left} jobs are left, because they were running. They were asked to stop. "
            "Run the command again to delete them."
        )
    return Answer({**asdict(gone), "deleted": True}, text, succeeded=not gone.left)


def _tenant_counts(counts: TenantDeletion) -> str:
    named = asdict(counts)
    del named["left"]
    return ", ".join(f"{count} {name}" for name, count in named.items())


def _typed_line(prompt: str) -> str:
    """Ask for one line, which Ctrl+C ends as it would outside of the event loop."""
    before = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        print(prompt, end="", file=sys.stderr, flush=True)
        return sys.stdin.readline().rstrip("\r\n")
    finally:
        signal.signal(signal.SIGINT, before)


def preview_schedule(arguments: Namespace) -> Answer:
    """Show coming runs. This needs no database."""
    recurrence = Recurrence.parse(arguments.rule, arguments.zone)
    runs = [run.isoformat() for run in preview(recurrence, datetime.now(UTC), arguments.count)]
    return Answer({"runs": runs}, "\n".join(runs))


def write_log() -> None:
    """Send the log to standard error, unless the application has set up its log already."""
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # logging.config silences every logger that exists before it, as these do in a command.
    for logger in logging.getLogger("fairlane").getChildren():
        logger.disabled = False


def load_named[T](path: str, wanted: type[T]) -> T:
    """Import what an operator named as ``module:attribute``, and begin the log."""
    module, _, attribute = path.partition(":")
    if not module or not attribute or module.startswith("."):
        raise ConfigurationError(f"{path!r} does not look like module:attribute.")
    if (here := str(Path.cwd())) not in sys.path:
        sys.path.insert(0, here)
    try:
        loaded = import_module(module)
    except ModuleNotFoundError as exc:
        if exc.name and not f"{module}.".startswith(f"{exc.name}."):
            raise ConfigurationError(
                f"{module} needs {exc.name!r}, which is neither in {here} nor installed in "
                f"{sys.prefix}. Install Fairlane and your application in the same environment."
            ) from exc
        hint = " Write the name of the module without .py." if module.endswith(".py") else ""
        raise ConfigurationError(f"Cannot import {exc.name!r} from {here}.{hint}") from exc
    except RuntimeError as exc:  # asyncio.run raises it, because the command has a loop already.
        exc.add_note(
            f"If {module} starts your program when it is imported, put that line below "
            "if __name__ == '__main__': so that the command can import the module."
        )
        raise
    write_log()
    found = getattr(loaded, attribute, None)
    if not isinstance(found, wanted):
        meant = [name for name, value in vars(loaded).items() if isinstance(value, wanted)]
        hint = f"Did you mean {module}:{meant[0]}?" if meant else f"There is none in {module}."
        raise ConfigurationError(f"{path!r} is not a {wanted.__name__}. {hint}")
    return found


def scope_of(arguments: Namespace) -> str | All | None:
    return ALL if arguments.all_tenants else arguments.tenant


def left_out(arguments: Namespace) -> str:
    """Say after an empty answer that the work of tenants was not looked at."""
    if scope_of(arguments) is not None:
        return ""
    return "\nThis covers only work without a tenant. For the rest give --tenant or --all-tenants."


def columns_for(arguments: Namespace, columns: Sequence[str]) -> Sequence[str]:
    """Say whose row it is when rows of several tenants are shown together."""
    return ("tenant", *columns) if arguments.all_tenants else columns


async def _job(client: Client, arguments: Namespace) -> Job:
    job = await client.get(arguments.job, tenant=arguments.tenant)
    if job is None:
        raise JobNotFoundError(arguments.job, tenant=arguments.tenant)
    return job


async def _expected(client: Client, arguments: Namespace) -> Job:
    """Read a job and make sure it is the version the operator looked at."""
    job = await _job(client, arguments)
    if job.generation != arguments.generation:
        raise StaleJobError(job.id)
    return job


def _settled(job: Job, *, succeeded: bool = True) -> Answer:
    text = f"Job {job.id} is {job.state}."
    if job.cancel_requested and job.state is JobState.RUNNING:
        text = f"Job {job.id} is running and was asked to stop."
    if job.outcome.error and job.state in (JobState.FAILED, JobState.UNCERTAIN):
        text += f" {job.outcome.error}"
    return Answer(job_document(job), text, succeeded)
