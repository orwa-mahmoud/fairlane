"""Cleanup in portable SQL."""

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from itertools import groupby
from typing import ClassVar, Final

from fairlane.domain.jobs.entities import ALL, All
from fairlane.domain.jobs.retention import Cleanup, Retention
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    for_tenant,
    micros,
    tenant_value,
)

ROWS_PER_TRANSACTION: Final = 200
"""Rows deleted at once, so that no other work waits for long."""
SECONDS_PER_DAY: Final = 86_400


@dataclass(frozen=True, slots=True)
class _Expiry:
    """Finds the expired rows of one table, oldest first, and deletes them by key."""

    table: str
    keys: tuple[str, ...]
    age: str
    """The column whose index gives the oldest rows without passing the others."""
    also: str
    """What has to hold besides the age. The table is called ``x``."""


_LIVE: Final = (
    "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = x.job_id"
    " AND j.state NOT IN ('succeeded', 'failed', 'cancelled'))"
)
_CAN_RUN_AGAIN: Final = (
    "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = x.job_id"
    " AND j.state NOT IN ('succeeded', 'cancelled'))"
)
"""A failed job may be retried, so its key has to last as long as the job."""
_SUCCEEDED: Final = _Expiry("fairlane_jobs", ("id",), "finished_at", "x.state = 'succeeded'")
_FAILED: Final = _Expiry("fairlane_jobs", ("id",), "finished_at", "x.state = 'failed'")
_CANCELLED: Final = _Expiry("fairlane_jobs", ("id",), "finished_at", "x.state = 'cancelled'")
_HISTORY: Final = _Expiry("fairlane_history", ("sequence",), "at", f"NOT {_LIVE}")
_KEYS: Final = _Expiry(
    "fairlane_idempotency_keys",
    ("tenant", "kind", "idempotency_key"),
    "created_at",
    f"NOT {_CAN_RUN_AGAIN}",
)
_EVENTS: Final = _Expiry("fairlane_events", ("sequence",), "settled_at", "x.state = 'sent'")
_SET_ASIDE: Final = _Expiry("fairlane_events", ("sequence",), "settled_at", "x.state = 'set_aside'")
_REFUSED: Final = _Expiry(
    "fairlane_refused_messages", ("sequence",), "refused_at", "x.try_again = 0"
)


class RetentionQueries(SqlBase):
    """Counts and deletes expired rows."""

    held_jobs: ClassVar[str]

    @for_tenant
    async def preview_cleanup(self, retention: Retention, *, tenant: str | All | None) -> Cleanup:
        async def count(expiry: _Expiry, cutoff: int) -> int:
            condition, values = _condition(expiry, cutoff, tenant)
            async with self._read() as session:
                rows = await session.rows(
                    " ".join(("SELECT COUNT(*) AS expired FROM", expiry.table, "x", condition)),
                    *values,
                )
            found: int = rows[0]["expired"]
            return found

        return await self._each(retention, count)

    @for_tenant
    async def clean_up(self, retention: Retention, *, tenant: str | All | None) -> Cleanup:
        async def delete(expiry: _Expiry, cutoff: int) -> int:
            deleted = since = 0
            while True:
                found = await self._oldest(expiry, cutoff, tenant, since)
                if found and expiry.table == "fairlane_jobs":
                    deleted += await self._delete_jobs_ended(cutoff, found)
                elif found:
                    deleted += await self._delete_rows(expiry, cutoff, tenant, found)
                if len(found) < ROWS_PER_TRANSACTION:
                    return deleted
                since = found[-1]["since"]

        return await self._each(retention, delete)

    async def _each(
        self, retention: Retention, act: Callable[[_Expiry, int], Awaitable[int]]
    ) -> Cleanup:
        """Apply one action to each kind of row that has an age limit."""
        async with self._read() as session:
            now = await self._now(session)

        async def run(expiry: _Expiry, days: float | None) -> int:
            return 0 if days is None else await act(expiry, now - micros(days * SECONDS_PER_DAY))

        return Cleanup(
            succeeded=await run(_SUCCEEDED, retention.succeeded_days),
            failed=await run(_FAILED, retention.failed_days)
            + await run(_CANCELLED, retention.failed_days),
            history=await run(_HISTORY, retention.history_days),
            keys=await run(_KEYS, retention.key_days),
            events=await run(_EVENTS, retention.event_days),
            refused=await run(_REFUSED, retention.refused_days)
            + await run(_SET_ASIDE, retention.refused_days),
        )

    async def _oldest(
        self, expiry: _Expiry, cutoff: int, tenant: str | All | None, since: int
    ) -> list[Row]:
        """Find the next expired rows. Those before ``since`` are gone, or stay for good reason."""
        condition, values = _condition(expiry, cutoff, tenant)
        find = (
            "SELECT",
            ", ".join(f"x.{name}" for name in expiry.keys),
            f", x.{expiry.age} AS since FROM {expiry.table} x",
            condition,
            f"AND x.{expiry.age} >= ? ORDER BY x.{expiry.age} LIMIT ?",
        )
        async with self._read() as session:
            return await session.rows(" ".join(find), *values, since, ROWS_PER_TRANSACTION)

    async def _delete_jobs_ended(self, cutoff: int, found: Sequence[Row]) -> int:
        """Delete jobs with their steps, unless one runs again since it was found."""
        job_ids = tuple(row["id"] for row in found)

        async def work(session: Session) -> int:
            await session.rows(self.held_jobs, job_ids)
            rows = await session.rows(
                "SELECT id, finished_at FROM fairlane_jobs WHERE id IN (?)", job_ids
            )
            ended = [row for row in rows if row["finished_at"] is not None]
            expired = tuple(row["id"] for row in ended if row["finished_at"] < cutoff)
            jobs, _ = await delete_with_steps(session, expired)
            return jobs

        return await self._transact(work)

    async def _delete_rows(
        self, expiry: _Expiry, cutoff: int, tenant: str | All | None, found: Sequence[Row]
    ) -> int:
        """Delete rows of another table, unless their job runs again since they were found."""
        condition, values = _condition(expiry, cutoff, tenant)
        *shared, key = expiry.keys
        same = (*(f"AND x.{name} = ?" for name in shared), f"AND x.{key} IN (?)")
        delete = " ".join((self.delete_from(expiry.table), condition, *same))
        # One order for all, so that two cleanups do not wait for each other.
        ordered = sorted(tuple(row[name] for name in expiry.keys) for row in found)

        async def work(session: Session) -> int:
            gone = 0
            for group, rows in groupby(ordered, key=lambda row: row[:-1]):
                gone += await session.run(delete, *values, *group, tuple(row[-1] for row in rows))
            return gone

        return await self._transact(work)

    def delete_from(self, table: str) -> str:
        """Start a DELETE that calls its table ``x``."""
        return " ".join(("DELETE FROM", table, "AS x"))


async def delete_with_steps(session: Session, job_ids: tuple[str, ...]) -> tuple[int, int]:
    """Delete jobs that are locked, and return how many, and how many steps they had."""
    if not job_ids:
        return 0, 0
    with_steps = await session.rows(
        "SELECT DISTINCT job_id FROM fairlane_steps WHERE job_id IN (?)", job_ids
    )
    steps = 0
    for row in with_steps:
        steps += await session.run("DELETE FROM fairlane_steps WHERE job_id = ?", row["job_id"])
    return await session.run("DELETE FROM fairlane_jobs WHERE id IN (?)", job_ids), steps


def _condition(
    expiry: _Expiry, cutoff: int, tenant: str | All | None
) -> tuple[str, tuple[object, ...]]:
    expired = f"WHERE {expiry.also} AND x.{expiry.age} < ?"
    if tenant is ALL:
        return expired, (cutoff,)
    return f"{expired} AND x.tenant = ?", (cutoff, tenant_value(tenant))
