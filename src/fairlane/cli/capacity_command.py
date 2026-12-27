"""The capacity command: read or replay the sums, then show the report."""

import json
from argparse import Namespace
from pathlib import Path

from fairlane.cli.capacity_text import capacity_text
from fairlane.cli.commands import Answer
from fairlane.domain.scheduling.fit import AskedSize
from fairlane.domain.scheduling.seen import WINDOW_SECONDS
from fairlane.domain.scheduling.sizing import report_of
from fairlane.errors import ConfigurationError
from fairlane.sdk.capacity import demand_document, demand_of_document
from fairlane.sdk.client import Client
from fairlane.sdk.documents import capacity_document


async def capacity(client: Client, arguments: Namespace) -> Answer:
    """Report observed demand and a size for a worker. Nothing is changed."""
    report = await client.capacity(
        window_seconds=arguments.hours * WINDOW_SECONDS,
        jobs_at_once=arguments.jobs_at_once,
        cpu_millicores=arguments.cpu_millicores,
        memory_mib=arguments.memory_mib,
    )
    if arguments.record is not None:
        _write_record(Path(arguments.record), demand_document(report.demand))
    return Answer(capacity_document(report), capacity_text(report))


def replay_capacity_command(arguments: Namespace) -> Answer:
    """Advise from a record file. This needs no database."""
    demand = demand_of_document(_read_record(Path(arguments.replay)))
    report = report_of(demand, asked=_asked(arguments))
    return Answer(capacity_document(report), capacity_text(report))


def _asked(arguments: Namespace) -> AskedSize:
    return AskedSize(
        jobs_at_once=arguments.jobs_at_once,
        cpu_millicores=arguments.cpu_millicores,
        memory_mib=arguments.memory_mib,
    )


def _write_record(path: Path, document: object) -> None:
    try:
        path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    except OSError as exc:
        raise ConfigurationError(
            f"Cannot write the capacity record {path.name}. Give a file that can be written."
        ) from exc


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
