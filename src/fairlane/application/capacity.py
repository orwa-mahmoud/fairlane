"""Reads observed demand and turns it into a capacity report."""

import json
from collections.abc import Mapping
from dataclasses import asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from fairlane.domain.jobs.ports import DueJob, EndedAttempt, JobStore
from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.memory import MemoryInUse
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.sizing import (
    HISTORY_ROWS,
    RECORD_VERSION,
    WAITING_ROWS,
    WINDOW_SECONDS,
    AskedSize,
    CapacityReport,
    Observed,
    report_of,
    require_possible,
)
from fairlane.domain.scheduling.tenants import TenantRule
from fairlane.domain.workers import (
    ComputeUse,
    ConnectionUse,
    StoredWorker,
    WorkerHealth,
    WorkerReport,
)
from fairlane.errors import ConfigurationError, InvalidJobError


async def read_capacity(
    store: JobStore,
    *,
    window_seconds: float = WINDOW_SECONDS,
    asked: AskedSize | None = None,
) -> tuple[CapacityReport, Observed]:
    """Read the queue and the workers, then advise. Nothing is written."""
    if window_seconds <= 0:
        raise InvalidJobError("The window must be longer than zero seconds.")
    workers = tuple(await store.workers())
    ends = await store.clock_now()
    starts = ends - timedelta(seconds=window_seconds)
    attempts = tuple(await store.ended_attempts(since=starts, limit=HISTORY_ROWS + 1))
    waiting = tuple(await store.due_waiting(limit=WAITING_ROWS + 1))
    observed = Observed(
        window_starts_at=starts,
        window_ends_at=ends,
        attempts=attempts[:HISTORY_ROWS],
        history_cut=len(attempts) > HISTORY_ROWS,
        waiting=waiting[:WAITING_ROWS],
        waiting_cut=len(waiting) > WAITING_ROWS,
        workers=workers,
        compute=_compute_of(workers),
    )
    report = report_of(observed, asked=asked, now=ends)
    require_possible(report)
    return report, observed


def replay_capacity(path: Path, *, asked: AskedSize | None = None) -> CapacityReport:
    """Advise from a record file. No database is opened."""
    observed = load_record(path)
    report = report_of(observed, asked=asked, now=observed.window_ends_at)
    require_possible(report)
    return report


def write_record(path: Path, observed: Observed) -> None:
    """Write the sums of a report. The file holds kinds and lanes, never tenants or ids."""
    path.write_text(json.dumps(_record_of(observed), indent=2), encoding="utf-8")


def load_record(path: Path) -> Observed:
    """Read a record written by ``write_record``."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigurationError(
            f"Cannot read the capacity record {path.name}. Give a file that --record wrote."
        ) from exc
    if not isinstance(document, dict) or document.get("version") != RECORD_VERSION:
        raise ConfigurationError(
            "That file is not a capacity record of this release. Write one with --record."
        )
    try:
        return _observed_of(document)
    except (KeyError, TypeError, ValueError) as exc:
        raise ConfigurationError(
            "That file is not a capacity record of this release. Write one with --record."
        ) from exc


def _compute_of(workers: tuple[StoredWorker, ...]) -> dict[str, ComputeUse]:
    found: dict[str, ComputeUse] = {}
    for worker in workers:
        for kind, used in worker.report.compute.items():
            previous = found.get(kind)
            if previous is None:
                found[kind] = used
                continue
            found[kind] = ComputeUse(
                attempts=previous.attempts + used.attempts,
                cpu_seconds=previous.cpu_seconds + used.cpu_seconds,
                cpu_shortest_seconds=min(previous.cpu_shortest_seconds, used.cpu_shortest_seconds),
                cpu_peak_seconds=max(previous.cpu_peak_seconds, used.cpu_peak_seconds),
                memory_peak_mib=max(previous.memory_peak_mib, used.memory_peak_mib),
            )
    return found


def _record_of(observed: Observed) -> dict[str, Any]:
    return {
        "version": RECORD_VERSION,
        "window_starts_at": observed.window_starts_at.isoformat(),
        "window_ends_at": observed.window_ends_at.isoformat(),
        "history_cut": observed.history_cut,
        "waiting_cut": observed.waiting_cut,
        "attempts": [_attempt_doc(attempt) for attempt in observed.attempts],
        "waiting": [_waiting_doc(job) for job in observed.waiting],
        "workers": [_worker_doc(worker) for worker in observed.workers],
    }


def _attempt_doc(attempt: EndedAttempt) -> dict[str, Any]:
    return {
        "kind": attempt.kind,
        "lane": attempt.lane,
        "started_at": attempt.started_at.isoformat(),
        "ended_at": attempt.ended_at.isoformat(),
        "due_at": attempt.due_at.isoformat(),
        "demand": asdict(attempt.demand),
    }


def _waiting_doc(job: DueJob) -> dict[str, Any]:
    return {
        "kind": job.kind,
        "lane": job.lane,
        "due_at": job.due_at.isoformat(),
        "demand": asdict(job.demand),
    }


def _worker_doc(worker: StoredWorker) -> dict[str, Any]:
    report = worker.report
    return {
        "name": report.name,
        "health": worker.health.value,
        "started_at": worker.started_at.isoformat(),
        "seen_at": worker.seen_at.isoformat(),
        "running": report.running,
        "stopping": report.stopping,
        "capacity": {
            "mode": report.capacity.mode.value,
            "total": asdict(report.capacity.total),
            "lanes": {
                lane: {
                    "kept": asdict(room.kept),
                    "most": None if room.most is None else asdict(room.most),
                }
                for lane, room in report.capacity.lanes.items()
            },
            "compute_most": None
            if report.capacity.compute_most is None
            else asdict(report.capacity.compute_most),
        },
        "used": {lane: asdict(amount) for lane, amount in report.used.items()},
        "used_by_compute": asdict(report.used_by_compute),
        "memory": None if report.memory is None else asdict(report.memory),
        "connections": None if report.connections is None else asdict(report.connections),
        "process_cpu_seconds": report.process_cpu_seconds,
        "process_memory_mib": report.process_memory_mib,
        "peak_used": None if report.peak_used is None else asdict(report.peak_used),
        "compute": {kind: asdict(used) for kind, used in report.compute.items()},
        "demands": {},
    }


def _observed_of(document: Mapping[str, Any]) -> Observed:
    workers = tuple(_stored_worker(item) for item in document["workers"])
    return Observed(
        window_starts_at=datetime.fromisoformat(document["window_starts_at"]),
        window_ends_at=datetime.fromisoformat(document["window_ends_at"]),
        attempts=tuple(_attempt_of(item) for item in document["attempts"]),
        history_cut=bool(document["history_cut"]),
        waiting=tuple(_waiting_of(item) for item in document["waiting"]),
        waiting_cut=bool(document.get("waiting_cut", False)),
        workers=workers,
        compute=_compute_of(workers),
    )


def _attempt_of(item: Mapping[str, Any]) -> EndedAttempt:
    return EndedAttempt(
        kind=item["kind"],
        lane=item["lane"],
        started_at=datetime.fromisoformat(item["started_at"]),
        ended_at=datetime.fromisoformat(item["ended_at"]),
        due_at=datetime.fromisoformat(item["due_at"]),
        demand=Resources(**item["demand"]),
    )


def _waiting_of(item: Mapping[str, Any]) -> DueJob:
    return DueJob(
        kind=item["kind"],
        lane=item["lane"],
        due_at=datetime.fromisoformat(item["due_at"]),
        demand=Resources(**item["demand"]),
    )


def _compute_use(stored: Mapping[str, Any]) -> ComputeUse:
    peak = float(stored["cpu_peak_seconds"])
    return ComputeUse(
        attempts=int(stored["attempts"]),
        cpu_seconds=float(stored["cpu_seconds"]),
        cpu_shortest_seconds=float(stored.get("cpu_shortest_seconds", peak)),
        cpu_peak_seconds=peak,
        memory_peak_mib=int(stored["memory_peak_mib"]),
    )


def _stored_worker(item: Mapping[str, Any]) -> StoredWorker:
    capacity = item["capacity"]
    memory = item.get("memory")
    connections = item.get("connections")
    peak = item.get("peak_used")
    report = WorkerReport(
        name=item["name"],
        running=item["running"],
        stopping=item["stopping"],
        capacity=Capacity(
            mode=Mode(capacity["mode"]),
            total=Resources(**capacity["total"]),
            lanes={
                lane: LaneRoom(
                    kept=Resources(**room["kept"]),
                    most=None if room["most"] is None else Resources(**room["most"]),
                )
                for lane, room in capacity["lanes"].items()
            },
            compute_most=None
            if capacity["compute_most"] is None
            else Resources(**capacity["compute_most"]),
        ),
        used={lane: Resources(**amount) for lane, amount in item["used"].items()},
        used_by_compute=Resources(**item["used_by_compute"]),
        tenant_rule=TenantRule(),
        tenant_rules={},
        demands={},
        memory=None if memory is None else MemoryInUse(**memory),
        connections=None if connections is None else ConnectionUse(**connections),
        process_cpu_seconds=item.get("process_cpu_seconds"),
        process_memory_mib=item.get("process_memory_mib"),
        peak_used=None if peak is None else Resources(**peak),
        compute={kind: _compute_use(used) for kind, used in item.get("compute", {}).items()},
    )
    return StoredWorker(
        report=report,
        health=WorkerHealth(item["health"]),
        started_at=datetime.fromisoformat(item["started_at"]),
        seen_at=datetime.fromisoformat(item["seen_at"]),
    )
