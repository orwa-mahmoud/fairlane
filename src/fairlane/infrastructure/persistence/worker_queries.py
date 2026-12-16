"""Worker reports in portable SQL."""

import json
from collections.abc import Sequence
from dataclasses import asdict
from typing import Any, Final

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
        text = json.dumps(_document(report))

        async def work(session: Session) -> bool:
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
            await session.run(
                "DELETE FROM fairlane_workers WHERE expected_at < ?",
                await self._now(session) - micros(LOST_KEPT_SECONDS),
            )

        if await self._transact(work):
            # Apart from the insert, or workers that start together could wait for each other.
            await self._transact(forget_the_lost)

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
    report = _report(row["name"], json.loads(row["report"]))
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
        "role": report.role,
        "running": report.running,
        "stopping": report.stopping,
        "usable": asdict(report.usable),
        "guarantees": {lane.value: asdict(room) for lane, room in report.guarantees.items()},
        "used": {lane.value: asdict(room) for lane, room in report.used.items()},
        "tenant_limits": {lane.value: limit for lane, limit in report.tenant_limits.items()},
        "kinds": [list(kind) for kind in report.kinds],
    }


def _report(name: str, document: dict[str, Any]) -> WorkerReport:
    def by_lane(field: str) -> dict[Lane, Resources]:
        return {Lane(lane): Resources(**room) for lane, room in document[field].items()}

    return WorkerReport(
        name=name,
        role=document["role"],
        running=document["running"],
        stopping=document["stopping"],
        usable=Resources(**document["usable"]),
        guarantees=by_lane("guarantees"),
        used=by_lane("used"),
        tenant_limits={Lane(lane): limit for lane, limit in document["tenant_limits"].items()},
        kinds=[(kind, version) for kind, version in document["kinds"]],
    )
