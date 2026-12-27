"""Events that wait for a broker, in portable SQL."""

import json
from collections.abc import Collection, Mapping, Sequence
from typing import Final
from uuid import uuid4

from fairlane.domain.bridges.events import ClaimedEvents, EventState, StoredEvent, tell
from fairlane.domain.jobs.entities import ALL, All, Job, JobState, Outcome
from fairlane.domain.jobs.policies import FINISHED
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    acting_for,
    for_tenant,
    instant,
    micros,
    only,
    tenant_name,
    tenant_value,
)

_INSERT: Final = (
    "INSERT INTO fairlane_events (id, tenant, job_id, kind, outcome, order_key, correlation_id,"
    " data, state, created_at, due_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'waiting', ?, ?)"
)
_NEXT: Final = (
    "SELECT x.sequence FROM fairlane_events x WHERE x.state = 'waiting' AND x.due_at <= ?"
    " AND NOT EXISTS (SELECT 1 FROM fairlane_events e WHERE e.state = 'waiting'"
    " AND e.tenant = x.tenant AND e.order_key = x.order_key AND e.sequence < x.sequence)"
    " ORDER BY x.sequence LIMIT ?"
)
"""The oldest events that are due, but none behind another one of its ordering key."""
_SENT: Final = (
    "UPDATE fairlane_events SET state = 'sent', settled_at = ?, claim = NULL, detail = NULL"
    " WHERE id = ? AND claim = ?"
)
_SET_ASIDE: Final = (
    "UPDATE fairlane_events SET state = 'set_aside', settled_at = ?, claim = NULL, detail = ?,"
    " tries = tries + 1 WHERE id = ? AND claim = ?"
)
_WAIT: Final = (
    "UPDATE fairlane_events SET due_at = ?, claim = NULL, tries = tries + 1"
    " WHERE id = ? AND claim = ?"
)
_RELEASE: Final = "UPDATE fairlane_events SET due_at = ?, claim = NULL WHERE id = ? AND claim = ?"


class EventQueries(SqlBase):
    """Stores what happened to jobs, and lends it to relays."""

    async def claim_events(self, *, limit: int, seconds: float) -> ClaimedEvents:
        claim = str(uuid4())

        async def find(session: Session) -> list[Row]:
            return await session.rows(_NEXT, await self._now(session), limit)

        async def take(session: Session) -> list[Row]:
            now = await self._now(session)
            # Another relay may have taken some since they were found.
            await session.run(
                "UPDATE fairlane_events SET claim = ?, due_at = ?"
                " WHERE sequence IN (?) AND state = 'waiting' AND due_at <= ?",
                claim,
                now + micros(seconds),
                chosen,
                now,
            )
            return await session.rows(
                "SELECT * FROM fairlane_events WHERE sequence IN (?) AND claim = ?"
                " ORDER BY sequence",
                chosen,
                claim,
            )

        with acting_for(ALL):
            chosen = tuple(row["sequence"] for row in await self._look(find))
            taken = await self._transact(take) if chosen else []
        return ClaimedEvents(claim=claim, events=[_event(row) for row in taken])

    async def settle_events(
        self,
        claimed: ClaimedEvents,
        *,
        sent: Collection[str],
        set_aside: Mapping[str, str],
        again_in: Mapping[str, float],
    ) -> None:
        async def work(session: Session) -> None:
            now = await self._now(session)
            claim = claimed.claim
            await session.run_each(_SENT, [(now, event_id, claim) for event_id in sent])
            await session.run_each(
                _SET_ASIDE, [(now, why, event_id, claim) for event_id, why in set_aside.items()]
            )
            await session.run_each(
                _WAIT,
                [(now + micros(wait), event_id, claim) for event_id, wait in again_in.items()],
            )

        with acting_for(ALL):
            await self._transact(work)

    async def release_events(self, claimed: ClaimedEvents) -> None:
        async def work(session: Session) -> None:
            now = await self._now(session)
            await session.run_each(
                _RELEASE, [(now, event.id, claimed.claim) for event in claimed.events]
            )

        with acting_for(ALL):
            await self._transact(work)

    @for_tenant
    async def events(
        self,
        *,
        tenant: str | All | None,
        state: EventState | None,
        before: int | None,
        limit: int,
    ) -> Sequence[StoredEvent]:
        condition, values = only(tenant=tenant, state=None if state is None else state.value)
        if before is not None:
            condition, values = condition + " AND sequence < ?", [*values, before]
        statement = "".join(
            (
                "SELECT * FROM fairlane_events WHERE 1 = 1",
                condition,
                " ORDER BY sequence DESC LIMIT ?",
            )
        )
        rows = await self._look(lambda session: session.rows(statement, *values, limit))
        return [_event(row) for row in rows]

    @for_tenant
    async def send_again(self, event_id: str, *, tenant: str | None) -> bool:
        async def work(session: Session) -> bool:
            changed = await session.run(
                "UPDATE fairlane_events SET state = 'waiting', due_at = ?, settled_at = NULL,"
                " tries = 0, detail = NULL WHERE id = ? AND tenant = ? AND state <> 'waiting'",
                await self._now(session),
                event_id,
                tenant_value(tenant),
            )
            return changed == 1

        return await self._transact(work)

    async def _tell_ended(
        self, session: Session, results: Sequence[tuple[Job, JobState, Outcome]], now: int
    ) -> None:
        """Store the events of jobs that have ended, in the transaction that ends them."""
        await session.run_each(
            _INSERT,
            [
                (
                    str(uuid4()),
                    tenant_value(job.submission.tenant),
                    job.id,
                    job.submission.kind,
                    state.value,
                    job.submission.ordering_key or job.id,
                    job.submission.correlation_id,
                    json.dumps(tell(job, state, outcome, from_micros(now)), ensure_ascii=False),
                    now,
                    now,
                )
                for job, state, outcome in results
                if state in FINISHED and job.submission.publish is not None
            ],
        )


def _event(row: Row) -> StoredEvent:
    ordered = row["order_key"] != row["job_id"]
    return StoredEvent(
        sequence=row["sequence"],
        id=row["id"],
        tenant=tenant_name(row["tenant"]),
        job_id=row["job_id"],
        kind=row["kind"],
        outcome=JobState(row["outcome"]),
        ordering_key=row["order_key"] if ordered else None,
        correlation_id=row["correlation_id"],
        data=json.loads(row["data"]),
        state=EventState(row["state"]),
        created_at=from_micros(row["created_at"]),
        settled_at=instant(row["settled_at"]),
        tries=row["tries"],
        detail=row["detail"],
    )
