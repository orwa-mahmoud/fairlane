"""Ended attempts and waiting jobs, for a capacity report."""

from collections.abc import Sequence
from datetime import datetime

from fairlane.domain.jobs.entities import ALL
from fairlane.domain.jobs.ports import DueJob, EndedAttempt
from fairlane.infrastructure.persistence.schema import from_micros, to_micros
from fairlane.infrastructure.persistence.sql_base import Session, SqlBase, acting_for, demand

_ENDED: str = (
    "SELECT j.kind AS kind, j.lane AS lane, h.started_at AS started_at, h.at AS ended_at,"
    " j.due_at AS due_at, j.cpu_millicores AS cpu_millicores, j.memory_mib AS memory_mib,"
    " j.processes AS processes"
    " FROM fairlane_history h JOIN fairlane_jobs j ON j.id = h.job_id"
    " WHERE h.started_at IS NOT NULL AND h.at >= ?"
    " AND h.event IN ('succeeded', 'retrying', 'failed', 'uncertain', 'cancelled', 'lease_lost')"
    " ORDER BY h.at DESC, h.sequence DESC LIMIT ?"
)
_WAITING: str = (
    "SELECT kind, lane, due_at, cpu_millicores, memory_mib, processes"
    " FROM fairlane_jobs WHERE state IN ('waiting', 'retrying') AND due_at <= ?"
    " ORDER BY due_at, sequence LIMIT ?"
)


class CapacityQueries(SqlBase):
    """Reads the bounded sums a capacity report needs."""

    async def clock_now(self) -> datetime:
        async def work(session: Session) -> datetime:
            return from_micros(await self._now(session))

        return await self._look(work)

    async def ended_attempts(self, *, since: datetime, limit: int) -> Sequence[EndedAttempt]:
        async def work(session: Session) -> list[EndedAttempt]:
            rows = await session.rows(_ENDED, to_micros(since), limit)
            return [
                EndedAttempt(
                    kind=row["kind"],
                    lane=row["lane"],
                    started_at=from_micros(row["started_at"]),
                    ended_at=from_micros(row["ended_at"]),
                    due_at=from_micros(row["due_at"]),
                    demand=demand(row),
                )
                for row in rows
            ]

        with acting_for(ALL):
            return await self._look(work)

    async def due_waiting(self, *, limit: int) -> Sequence[DueJob]:
        async def work(session: Session) -> list[DueJob]:
            now = await self._now(session)
            rows = await session.rows(_WAITING, now, limit)
            return [
                DueJob(
                    kind=row["kind"],
                    lane=row["lane"],
                    due_at=from_micros(row["due_at"]),
                    demand=demand(row),
                )
                for row in rows
            ]

        with acting_for(ALL):
            return await self._look(work)
