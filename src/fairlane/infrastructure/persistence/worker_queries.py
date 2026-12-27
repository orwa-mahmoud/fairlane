"""Worker reports in portable SQL."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from typing import Any, Final

from fairlane.domain.scheduling.capacity import Capacity, LaneRoom, Mode
from fairlane.domain.scheduling.memory import MemoryInUse
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import TenantRule
from fairlane.domain.workers import (
    ComputeUse,
    ConnectionUse,
    StoredWorker,
    WorkerHealth,
    WorkerReport,
)
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    micros,
    tenant_name,
    tenant_value,
)

REPORTS_MISSED: Final = 3
"""A worker counts as lost after this many reports failed to arrive."""
LOST_KEPT_SECONDS: Final = 86_400.0
"""How long a lost worker stays listed."""


class WorkerQueries(SqlBase):
    """Stores and lists worker reports."""

    async def report_worker(self, report: WorkerReport, *, next_in_seconds: float) -> None:
        text = json.dumps(_document(report))
        rules = {
            tenant_value(tenant): None if rule is None else json.dumps(asdict(rule))
            for tenant, rule in report.tenant_rules.items()
        }

        async def work(session: Session) -> bool:
            await self._store_rules(session, report.name, rules)
            now = await self._now(session)
            expected_at = now + micros(REPORTS_MISSED * next_in_seconds)
            updated = await session.run(
                "UPDATE fairlane_workers SET seen_at = ?, expected_at = ?, report = ?"
                " WHERE name = ?",
                now,
                expected_at,
                text,
                report.name,
            )
            if updated:
                return False
            await session.run(
                "INSERT INTO fairlane_workers (name, started_at, seen_at, expected_at, report)"
                " VALUES (?, ?, ?, ?, ?)",
                report.name,
                now,
                now,
                expected_at,
                text,
            )
            return True

        async def forget_the_lost(session: Session) -> None:
            lost = await session.rows(
                "SELECT name FROM fairlane_workers WHERE expected_at < ? ORDER BY name",
                await self._now(session) - micros(LOST_KEPT_SECONDS),
            )
            for row in lost:
                await _forget(session, row["name"])

        if await self._transact(work):
            # Apart from the insert, or workers that start together could wait for each other.
            await self._transact(forget_the_lost)

    async def remove_worker(self, name: str) -> None:
        async def work(session: Session) -> None:
            await _forget(session, name)

        await self._transact(work)

    async def _store_rules(
        self, session: Session, worker: str, rules: Mapping[str, str | None]
    ) -> None:
        """Write only what changed, because a worker reports the same limits again and again."""
        rows = await session.rows(
            "SELECT tenant, tenant_rule FROM fairlane_worker_tenants WHERE worker = ?", worker
        )
        stored = {row["tenant"]: row["tenant_rule"] for row in rows}
        old, new = stored.items() - rules.items(), rules.items() - stored.items()
        await session.run_each(
            "DELETE FROM fairlane_worker_tenants WHERE worker = ? AND tenant = ?",
            [(worker, tenant) for tenant, _ in sorted(old, key=_first)],
        )
        await session.run_each(
            "INSERT INTO fairlane_worker_tenants (worker, tenant, tenant_rule) VALUES (?, ?, ?)",
            [(worker, tenant, rule) for tenant, rule in sorted(new, key=_first)],
        )

    async def workers(self) -> Sequence[StoredWorker]:
        async with self._read() as session:
            now = await self._now(session)
            rows = await session.rows("SELECT * FROM fairlane_workers ORDER BY name")
            found = await session.rows("SELECT * FROM fairlane_worker_tenants")
        rules: dict[str, dict[str | None, TenantRule | None]] = {}
        for each in found:
            text = each["tenant_rule"]
            rule = None if text is None else TenantRule(**json.loads(text))
            rules.setdefault(each["worker"], {})[tenant_name(each["tenant"])] = rule
        return [_worker(row, now, rules.get(row["name"], {})) for row in rows]


async def _forget(session: Session, name: str) -> None:
    await session.run("DELETE FROM fairlane_worker_tenants WHERE worker = ?", name)
    await session.run("DELETE FROM fairlane_workers WHERE name = ?", name)


def _first(entry: tuple[str, str | None]) -> str:
    return entry[0]


def _worker(row: Row, now: int, rules: Mapping[str | None, TenantRule | None]) -> StoredWorker:
    report = _report(row["name"], json.loads(row["report"]), rules)
    if row["expected_at"] < now:
        health = WorkerHealth.LOST
    else:
        health = WorkerHealth.STOPPING if report.stopping else WorkerHealth.RUNNING
    return StoredWorker(
        report=report,
        health=health,
        started_at=from_micros(row["started_at"]),
        seen_at=from_micros(row["seen_at"]),
    )


def _document(report: WorkerReport) -> dict[str, Any]:
    return {
        "running": report.running,
        "stopping": report.stopping,
        "capacity": asdict(report.capacity),
        "used": {lane: asdict(amount) for lane, amount in report.used.items()},
        "used_by_compute": asdict(report.used_by_compute),
        "tenant_rule": None if report.tenant_rule is None else asdict(report.tenant_rule),
        "memory": None if report.memory is None else asdict(report.memory),
        "kinds": [[*kind, asdict(demand)] for kind, demand in report.demands.items()],
        "connections": None if report.connections is None else asdict(report.connections),
        "process_cpu_seconds": report.process_cpu_seconds,
        "process_memory_mib": report.process_memory_mib,
        "peak_used": None if report.peak_used is None else asdict(report.peak_used),
        "compute": {kind: asdict(used) for kind, used in report.compute.items()},
    }


def _report(
    name: str, document: dict[str, Any], rules: Mapping[str | None, TenantRule | None]
) -> WorkerReport:
    memory = document.get("memory")
    return WorkerReport(
        name=name,
        running=document["running"],
        stopping=document["stopping"],
        capacity=_capacity(document),
        used={lane: Resources(**amount) for lane, amount in document["used"].items()},
        used_by_compute=Resources(**document.get("used_by_compute", {})),
        tenant_rule=_tenant_rule(document),
        tenant_rules=rules,
        demands={
            # Release 0.1 left the kind and the version alone.
            (kind, version): Resources(**(demand[0] if demand else {}))
            for kind, version, *demand in document["kinds"]
        },
        memory=MemoryInUse(**memory) if memory else None,
        connections=_connections(document.get("connections")),
        process_cpu_seconds=document.get("process_cpu_seconds"),
        process_memory_mib=document.get("process_memory_mib"),
        peak_used=_peak(document.get("peak_used")),
        compute=_compute(document.get("compute")),
    )


def _connections(stored: dict[str, Any] | None) -> ConnectionUse | None:
    return None if not stored else ConnectionUse(**stored)


def _peak(stored: dict[str, int] | None) -> Resources | None:
    return None if not stored else Resources(**stored)


def _compute(stored: dict[str, Any] | None) -> dict[str, ComputeUse]:
    if not stored:
        return {}
    return {kind: _compute_use(used) for kind, used in stored.items()}


def _compute_use(stored: dict[str, Any]) -> ComputeUse:
    peak = stored["cpu_peak_seconds"]
    return ComputeUse(
        attempts=stored["attempts"],
        cpu_seconds=stored["cpu_seconds"],
        cpu_shortest_seconds=stored.get("cpu_shortest_seconds", peak),
        cpu_peak_seconds=peak,
        memory_peak_mib=stored["memory_peak_mib"],
    )


def _tenant_rule(document: dict[str, Any]) -> TenantRule | None:
    if "tenant_limits" in document:  # Left by a worker of release 0.1, whose limits were by lane.
        return TenantRule(lanes=document["tenant_limits"])
    stored = document["tenant_rule"]
    return None if stored is None else TenantRule(**stored)


def _capacity(document: dict[str, Any]) -> Capacity:
    if "capacity" not in document:  # Left by a worker of release 0.1.
        guarantees = document["guarantees"].items()
        return Capacity(
            mode=Mode.WEIGHTED,
            total=Resources(**document["usable"]),
            lanes={lane: LaneRoom(kept=Resources(**kept)) for lane, kept in guarantees},
        )
    stored = document["capacity"]
    return Capacity(
        mode=Mode(stored["mode"]),
        total=Resources(**stored["total"]),
        lanes={
            lane: LaneRoom(kept=Resources(**room["kept"]), most=_most(room["most"]))
            for lane, room in stored["lanes"].items()
        },
        compute_most=_most(stored["compute_most"]),
    )


def _most(amount: dict[str, int] | None) -> Resources | None:
    return None if amount is None else Resources(**amount)
