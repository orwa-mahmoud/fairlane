"""Worker reports in portable SQL."""

from collections.abc import Sequence
from typing import Final

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.workers import StoredWorker, WorkerHealth, WorkerReport
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import Row, Session, SqlBase, micros

REPORTS_MISSED: Final = 3
"""A worker counts as lost after this many reports failed to arrive."""
LOST_KEPT_SECONDS: Final = 86_400.0
"""How long a lost worker stays listed."""


class WorkerQueries(SqlBase):
    """Stores and lists worker reports."""

    async def report_worker(self, report: WorkerReport, *, next_in_seconds: float) -> None:
        amounts = (
            report.used.cpu_millicores,
            report.used.memory_mib,
            report.used.tasks,
            report.used.processes,
            report.usable.cpu_millicores,
            report.usable.memory_mib,
            report.usable.tasks,
            report.usable.processes,
        )

        async def work(session: Session) -> None:
            now = await self._now(session)
            expected_at = now + micros(REPORTS_MISSED * next_in_seconds)
            state = (now, expected_at, int(report.stopping), report.running, *amounts)
            updated = await session.run(
                "UPDATE fairlane_workers SET seen_at = ?, expected_at = ?, stopping = ?,"
                " running = ?, used_cpu_millicores = ?, used_memory_mib = ?, used_tasks = ?,"
                " used_processes = ?, usable_cpu_millicores = ?, usable_memory_mib = ?,"
                " usable_tasks = ?, usable_processes = ? WHERE name = ?",
                *state,
                report.name,
            )
            if updated:
                return
            await session.run(
                "INSERT INTO fairlane_workers (name, role, lanes, started_at, seen_at,"
                " expected_at, stopping, running, used_cpu_millicores, used_memory_mib,"
                " used_tasks, used_processes, usable_cpu_millicores, usable_memory_mib,"
                " usable_tasks, usable_processes)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                report.name,
                report.role,
                ",".join(lane.value for lane in report.lanes),
                now,
                *state,
            )
            await session.run(
                "DELETE FROM fairlane_workers WHERE expected_at < ?",
                now - micros(LOST_KEPT_SECONDS),
            )

        await self._transact(work)

    async def remove_worker(self, name: str) -> None:
        async def work(session: Session) -> None:
            await session.run("DELETE FROM fairlane_workers WHERE name = ?", name)

        await self._transact(work)

    async def workers(self) -> Sequence[StoredWorker]:
        async with self._read() as session:
            now = await self._now(session)
            rows = await session.rows("SELECT * FROM fairlane_workers ORDER BY name")
        return [_worker(row, now) for row in rows]


def _worker(row: Row, now: int) -> StoredWorker:
    if row["expected_at"] < now:
        health = WorkerHealth.LOST
    else:
        health = WorkerHealth.STOPPING if row["stopping"] else WorkerHealth.RUNNING

    def amounts(prefix: str) -> Resources:
        return Resources(
            cpu_millicores=row[f"{prefix}_cpu_millicores"],
            memory_mib=row[f"{prefix}_memory_mib"],
            tasks=row[f"{prefix}_tasks"],
            processes=row[f"{prefix}_processes"],
        )

    return StoredWorker(
        report=WorkerReport(
            name=row["name"],
            role=row["role"],
            lanes=[Lane(lane) for lane in row["lanes"].split(",")],
            running=row["running"],
            used=amounts("used"),
            usable=amounts("usable"),
            stopping=bool(row["stopping"]),
        ),
        health=health,
        started_at=from_micros(row["started_at"]),
        seen_at=from_micros(row["seen_at"]),
    )
