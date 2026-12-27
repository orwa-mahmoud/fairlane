"""A capacity record as JSON values, without opening a file or the database.

``asdict`` writes the sums. ``plain`` turns times and enums into JSON values.
Reading back builds the nested types by hand.
"""

from collections.abc import Mapping
from dataclasses import asdict
from datetime import datetime
from enum import Enum
from typing import Any

from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import (
    RECORD_VERSION,
    Demand,
    KindSeen,
    TimeSeen,
    WaitingSeen,
    WorkerSeen,
)
from fairlane.domain.workers import ConnectionUse
from fairlane.errors import ConfigurationError


def demand_document(demand: Demand) -> dict[str, Any]:
    """Describe the sums of a report. The document holds kinds and lanes, never tenants or ids."""
    return {"version": RECORD_VERSION, **plain(asdict(demand))}


def demand_of_document(document: Mapping[str, Any]) -> Demand:
    """Read a record written by ``demand_document``."""
    if document.get("version") != RECORD_VERSION:
        raise ConfigurationError(
            "That file is not a capacity record of this release. Write one with --record."
        )
    try:
        return Demand(
            window_starts_at=datetime.fromisoformat(document["window_starts_at"]),
            window_ends_at=datetime.fromisoformat(document["window_ends_at"]),
            history_rows=int(document["history_rows"]),
            history_cut=bool(document["history_cut"]),
            waiting_cut=bool(document["waiting_cut"]),
            kinds=tuple(_kind_of(item) for item in document["kinds"]),
            workers=tuple(_worker_of(item) for item in document["workers"]),
            waiting=tuple(_waiting_of(item) for item in document["waiting"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ConfigurationError(
            "That file is not a capacity record of this release. Write one with --record."
        ) from exc


def plain(value: Any) -> Any:
    """Turn times and enums into JSON values. Nested dicts and lists are walked."""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {name: plain(item) for name, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(item) for item in value]
    return value


def _kind_of(item: Mapping[str, Any]) -> KindSeen:
    waiting = item.get("waiting")
    child = item.get("child_cpu")
    return KindSeen(
        kind=item["kind"],
        lane=item["lane"],
        attempts=int(item["attempts"]),
        per_minute=float(item["per_minute"]),
        running=_time_of(item["running"]),
        waiting=None if waiting is None else _time_of(waiting),
        reserved=Resources(**item["reserved"]),
        compute=bool(item["compute"]),
        child_cpu=None if child is None else _time_of(child),
        child_memory_mib=item.get("child_memory_mib"),
        too_few=bool(item["too_few"]),
    )


def _time_of(item: Mapping[str, Any]) -> TimeSeen:
    return TimeSeen(
        attempts=int(item["attempts"]),
        shortest=float(item["shortest"]),
        longest=float(item["longest"]),
        average=None if item.get("average") is None else float(item["average"]),
        typical=None if item.get("typical") is None else float(item["typical"]),
    )


def _worker_of(item: Mapping[str, Any]) -> WorkerSeen:
    peak = item.get("peak_used")
    connections = item.get("connections")
    return WorkerSeen(
        name=item["name"],
        health=item["health"],
        mode=Mode(item["mode"]),
        running=int(item["running"]),
        used=Resources(**item["used"]),
        total=Resources(**item["total"]),
        peak_used=None if peak is None else Resources(**peak),
        process_cpu_seconds=item.get("process_cpu_seconds"),
        process_memory_mib=item.get("process_memory_mib"),
        connections=None if connections is None else ConnectionUse(**connections),
        paused=bool(item["paused"]),
    )


def _waiting_of(item: Mapping[str, Any]) -> WaitingSeen:
    return WaitingSeen(
        kind=item["kind"],
        lane=item["lane"],
        jobs=int(item["jobs"]),
        oldest_due_at=datetime.fromisoformat(item["oldest_due_at"]),
    )
