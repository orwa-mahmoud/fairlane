"""Cleanup in portable SQL."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final

from fairlane.domain.jobs.entities import ALL, All
from fairlane.domain.jobs.retention import Cleanup, Retention
from fairlane.infrastructure.persistence.sql_base import (
    Session,
    SqlBase,
    for_tenant,
    micros,
    tenant_value,
)

ROWS_PER_TRANSACTION: Final = 200
SECONDS_PER_DAY: Final = 86_400


@dataclass(frozen=True, slots=True)
class _Expiry:
    """Finds the expired rows of one table and deletes them by key."""

    table: str
    keys: tuple[str, ...]
    expired: str
    """The condition, with the cutoff as its only value. The table is called ``x``."""


_LIVE: Final = (
    "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = x.job_id"
    " AND j.state NOT IN ('succeeded', 'failed', 'cancelled'))"
)
_CAN_RUN_AGAIN: Final = (
    "EXISTS (SELECT 1 FROM fairlane_jobs j WHERE j.id = x.job_id"
    " AND j.state NOT IN ('succeeded', 'cancelled'))"
)
"""A failed job may be retried, so its key has to last as long as the job."""
_SUCCEEDED: Final = _Expiry("fairlane_jobs", ("id",), "x.state = 'succeeded' AND x.finished_at < ?")
_FAILED: Final = _Expiry(
    "fairlane_jobs", ("id",), "x.state IN ('failed', 'cancelled') AND x.finished_at < ?"
)
_HISTORY: Final = _Expiry("fairlane_history", ("sequence",), "x.at < ? AND NOT " + _LIVE)
_KEYS: Final = _Expiry(
    "fairlane_idempotency_keys",
    ("tenant", "kind", "idempotency_key"),
    "x.created_at < ? AND NOT " + _CAN_RUN_AGAIN,
)


class RetentionQueries(SqlBase):
    """Counts and deletes expired rows."""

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
            total = 0
            while True:
                found, deleted = await self._delete_some(expiry, cutoff, tenant)
                total += deleted
                if found < ROWS_PER_TRANSACTION:
                    return total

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
            failed=await run(_FAILED, retention.failed_days),
            history=await run(_HISTORY, retention.history_days),
            keys=await run(_KEYS, retention.key_days),
        )

    async def _delete_some(
        self, expiry: _Expiry, cutoff: int, tenant: str | All | None
    ) -> tuple[int, int]:
        """Delete one batch in its own transaction. Return how many rows were found and deleted."""
        condition, values = _condition(expiry, cutoff, tenant)
        keys = ", ".join(f"x.{key}" for key in expiry.keys)
        find = " ".join(
            ("SELECT", keys, "FROM", expiry.table, "x", condition, "ORDER BY", keys, "LIMIT ?")
        )
        # The condition is repeated, because a row may have come back to life since it was found.
        same_row = " AND ".join(f"x.{key} = ?" for key in expiry.keys)
        delete = " ".join((self.delete_from(expiry.table), condition, "AND", same_row))

        async def work(session: Session) -> tuple[int, int]:
            found = await session.rows(find, *values, ROWS_PER_TRANSACTION)
            deleted = 0
            for row in found:
                key = [row[name] for name in expiry.keys]
                if expiry.table == "fairlane_jobs":
                    deleted += await self._delete_job(session, delete, *values, *key)
                else:
                    deleted += await session.run(delete, *values, *key)
            return len(found), deleted

        return await self._transact(work)

    async def _delete_job(self, session: Session, delete: str, *values: object) -> int:
        """Delete a job with its steps if it still fits. Its id is the last value."""
        gone = await session.run(delete, *values)
        if gone:
            await session.run("DELETE FROM fairlane_steps WHERE job_id = ?", values[-1])
        return gone

    def delete_from(self, table: str) -> str:
        """Start a DELETE that calls its table ``x``."""
        return " ".join(("DELETE FROM", table, "AS x"))


def _condition(
    expiry: _Expiry, cutoff: int, tenant: str | All | None
) -> tuple[str, tuple[object, ...]]:
    if tenant is ALL:
        return f"WHERE {expiry.expired}", (cutoff,)
    return f"WHERE {expiry.expired} AND x.tenant = ?", (cutoff, tenant_value(tenant))
