"""A capacity record as JSON values, without opening a file or the database."""

from collections.abc import Mapping
from dataclasses import asdict
from datetime import datetime
from typing import Any

from fairlane.application.capacity import advise
from fairlane.domain.scheduling.capacity import Mode
from fairlane.domain.scheduling.fit import AskedSize
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.seen import (
    RECORD_VERSION,
    Demand,
    KindSeen,
    TimeSeen,
    WaitingSeen,
    WorkerSeen,
)
from fairlane.domain.scheduling.sizing import CapacityReport
from fairlane.domain.workers import ConnectionUse
from fairlane.errors import ConfigurationError


def demand_document(demand: Demand) -> dict[str, Any]:
    """Describe the sums of a report. The document holds kinds and lanes, never tenants or ids."""
    return {
        "version": RECORD_VERSION,
        "window_starts_at": demand.window_starts_at.isoformat(),
        "window_ends_at": demand.window_ends_at.isoformat(),
        "history_rows": demand.history_rows,
        "history_cut": demand.history_cut,
        "waiting_cut": demand.waiting_cut,
        "kinds": [_kind_document(kind) for kind in demand.kinds],
        "workers": [_worker_document(worker) for worker in demand.workers],
        "waiting": [_waiting_document(item) for item in demand.waiting],
    }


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
            waiting_cut=bool(document.get("waiting_cut", False)),
            kinds=tuple(_kind_of(item) for item in document["kinds"]),
            workers=tuple(_worker_of(item) for item in document["workers"]),
            waiting=tuple(_waiting_of(item) for item in document["waiting"]),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ConfigurationError(
            "That file is not a capacity record of this release. Write one with --record."
        ) from exc


def advise_demand(
    demand: Demand,
    *,
    jobs_at_once: int | None = None,
    cpu_millicores: int | None = None,
    memory_mib: int | None = None,
) -> CapacityReport:
    """Advise from sums already read."""
    return advise(
        demand,
        asked=AskedSize(
            jobs_at_once=jobs_at_once,
            cpu_millicores=cpu_millicores,
            memory_mib=memory_mib,
        ),
    )


def replay_capacity(
    document: Mapping[str, Any],
    *,
    jobs_at_once: int | None = None,
    cpu_millicores: int | None = None,
    memory_mib: int | None = None,
) -> CapacityReport:
    """Advise from a record. This needs no database."""
    return advise_demand(
        demand_of_document(document),
        jobs_at_once=jobs_at_once,
        cpu_millicores=cpu_millicores,
        memory_mib=memory_mib,
    )


def _kind_document(kind: KindSeen) -> dict[str, Any]:
    return {
        "kind": kind.kind,
        "lane": kind.lane,
        "attempts": kind.attempts,
        "per_minute": kind.per_minute,
        "running": asdict(kind.running),
        "waiting": None if kind.waiting is None else asdict(kind.waiting),
        "reserved": asdict(kind.reserved),
        "compute": kind.compute,
        "child_cpu": None if kind.child_cpu is None else asdict(kind.child_cpu),
        "child_memory_mib": kind.child_memory_mib,
        "too_few": kind.too_few,
    }


def _worker_document(worker: WorkerSeen) -> dict[str, Any]:
    return {
        "name": worker.name,
        "health": worker.health,
        "mode": worker.mode.value,
        "running": worker.running,
        "used": asdict(worker.used),
        "total": asdict(worker.total),
        "left": asdict(worker.left),
        "peak_used": None if worker.peak_used is None else asdict(worker.peak_used),
        "process_cpu_seconds": worker.process_cpu_seconds,
        "process_memory_mib": worker.process_memory_mib,
        "connections": None if worker.connections is None else asdict(worker.connections),
        "paused": worker.paused,
        "counted_as_asked": worker.counted_as_asked,
    }


def _waiting_document(item: WaitingSeen) -> dict[str, Any]:
    return {
        "kind": item.kind,
        "lane": item.lane,
        "jobs": item.jobs,
        "oldest_due_at": item.oldest_due_at.isoformat(),
    }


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
        left=Resources(**item["left"]),
        peak_used=None if peak is None else Resources(**peak),
        process_cpu_seconds=item.get("process_cpu_seconds"),
        process_memory_mib=item.get("process_memory_mib"),
        connections=None if connections is None else ConnectionUse(**connections),
        paused=bool(item["paused"]),
        counted_as_asked=bool(item.get("counted_as_asked", True)),
    )


def _waiting_of(item: Mapping[str, Any]) -> WaitingSeen:
    return WaitingSeen(
        kind=item["kind"],
        lane=item["lane"],
        jobs=int(item["jobs"]),
        oldest_due_at=datetime.fromisoformat(item["oldest_due_at"]),
    )
