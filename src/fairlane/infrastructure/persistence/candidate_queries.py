"""Finds a few startable jobs of each tenant without reading the whole backlog.

Asking for every waiting job whether an earlier one of its ordering key exists would make a round
grow with the length of a conversation. Instead each key is looked up once: a page of the most
urgent jobs names some keys, the first waiting job of each key is its only candidate, and the next
page leaves those keys out.
"""

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from math import ceil
from typing import ClassVar, Final

from fairlane.domain.jobs.entities import Lane
from fairlane.domain.jobs.ports import LARGEST_GROUP, WorkFilter
from fairlane.domain.scheduling.ports import Candidate
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import Row, Session, SqlBase, demand, tenant_name

JOBS_PER_TENANT: Final = 8
"""The fewest candidates looked for per tenant and lane. The oldest job is always considered as
well."""
LATER_PAGE: Final = 64
"""The fewest waiting jobs read per tenant when the first few were held up by their keys."""
MOST_KEYS: Final = 1000
"""Ordering keys left out of later pages. A tenant with more has had enough candidates."""
MAX_PARAMETERS: Final = 2000
"""Values bound per statement. SQL Server accepts 2,100."""

_JOBS: Final = (
    "SELECT * FROM (SELECT j.id, j.sequence, j.tenant, j.lane, j.priority, j.due_at,"
    " j.cpu_millicores, j.memory_mib, j.processes, j.ordering_key, j.active_key,"
    " j.attempts, j.attempt_limit"
    " FROM fairlane_jobs j"
)
_WAITING: Final = (
    " WHERE j.state = 'waiting' AND j.lane = ? AND j.tenant = ?"
    " AND j.cpu_millicores <= ? AND j.memory_mib <= ? AND j.processes <= ?"
)
_WITHOUT_KEYS: Final = " AND (j.ordering_key IS NULL OR j.ordering_key NOT IN (?))"
_MOST_URGENT: Final = " ORDER BY j.priority DESC, j.sequence LIMIT ?) bounded"
_OLDEST: Final = " ORDER BY j.sequence LIMIT ?) bounded"
_THESE: Final = " AND j.sequence IN (?)) bounded"
_FIRST_OF_KEYS: Final = (
    " AS first_waiting FROM fairlane_jobs"
    " WHERE tenant = ? AND ordering_key IN (?) AND state = 'waiting' GROUP BY tenant, ordering_key"
)
_STARTED_KEYS: Final = (
    "SELECT tenant, active_key FROM fairlane_jobs WHERE tenant = ? AND active_key IN (?)"
)

type _Part = tuple[str, tuple[object, ...]]
"""One SELECT of a combined statement, with its values."""


@dataclass(slots=True)
class _Search:
    """The candidates of one tenant and lane found so far."""

    tenant: str
    scope: tuple[object, ...]
    """The lane, the tenant and the most a job there may need."""
    wanted: int
    """How many candidates are enough."""
    found: dict[int, Row] = field(default_factory=dict)
    keys: set[str] = field(default_factory=set)
    finished: bool = False

    @property
    def page(self) -> int:
        return max(LATER_PAGE, self.wanted) if self.keys else self.wanted

    def take(self, rows: Sequence[Row]) -> set[str]:
        """Keep the jobs on a page that need no key looked up, and return the new keys on it."""
        self.keep(
            row for row in rows if row["ordering_key"] is None or row["active_key"] is not None
        )
        on_page = {row["ordering_key"] for row in self.mine(rows)} - {None}
        new = on_page - self.keys
        self.keys |= new
        return new

    def keep(self, rows: Iterable[Row]) -> None:
        self.found |= {row["sequence"]: row for row in self.mine(rows)}

    def mine(self, rows: Iterable[Row]) -> list[Row]:
        return [row for row in rows if (row["lane"], row["tenant"]) == self.scope[:2]]

    def candidates(self) -> list[Row]:
        """Keep the most urgent jobs and the oldest one, which its priority could hide."""
        by_age = sorted(self.found.values(), key=lambda row: row["sequence"])
        urgent = sorted(by_age, key=lambda row: -row["priority"])[: self.wanted]
        return urgent + [row for row in by_age[:1] if row not in urgent]


class CandidateQueries(SqlBase):
    """Reads the jobs a worker chooses from."""

    oldest_job_hint: ClassVar[str] = ""
    """Follows the table name when the oldest job is looked for, if a database needs telling to
    use the index for it."""
    lowest_sequence: ClassVar[str] = "MIN(sequence)"
    """The first waiting job of an ordering key, written so that the index answers it."""

    async def _candidates(
        self, session: Session, work: WorkFilter, tenants: Sequence[Row], room: int
    ) -> list[Candidate]:
        if not work.kinds or not tenants:
            return []
        # Together the tenants fill the room. If some have too few jobs, the next round goes on.
        wanted = max(JOBS_PER_TENANT, ceil(min(room, LARGEST_GROUP) / len(tenants)))
        searches = [_search(row, work, wanted) for row in tenants]
        kinds = tuple(part for kind in work.kinds for part in kind)
        handled = " OR ".join(["j.kind = ? AND j.payload_version = ?"] * len(work.kinds))
        waiting = _WAITING + " AND (" + handled + ")"
        eligible = _JOBS + waiting
        oldest = _JOBS + self.oldest_job_hint + waiting + _OLDEST
        first_page = True
        while open_searches := [search for search in searches if not search.finished]:
            asked = [search.page for search in open_searches]
            pages = [_page(search, eligible, kinds) for search in open_searches]
            if first_page:
                pages += [(oldest, (*search.scope, *kinds, 1)) for search in open_searches]
                first_page = False
            rows = await _combined(session, pages)
            await self._follow_keys(session, open_searches, rows, eligible, kinds)
            for search, limit in zip(open_searches, asked, strict=True):
                enough = len(search.found) >= wanted or len(search.keys) >= MOST_KEYS
                search.finished = enough or len(search.mine(rows)) < limit
        return [_candidate(row) for search in searches for row in search.candidates()]

    async def _follow_keys(
        self,
        session: Session,
        searches: Sequence[_Search],
        rows: Sequence[Row],
        eligible: str,
        kinds: tuple[object, ...],
    ) -> None:
        """Take the jobs on a page that may start, and the first job of every new key."""
        new = [(search.tenant, tuple(keys)) for search in searches if (keys := search.take(rows))]
        heads = await self._first_of_free_keys(session, new)
        # A key's first job may be in another lane or need another worker, so it is checked again.
        wanted = [
            (eligible + _THESE, (*search.scope, *kinds, tuple(heads[search.tenant])))
            for search in searches
            if search.tenant in heads
        ]
        startable = await _combined(session, wanted)
        for search in searches:
            search.keep(startable)

    async def _first_of_free_keys(
        self, session: Session, keys: Sequence[tuple[str, tuple[str, ...]]]
    ) -> dict[str, list[int]]:
        """Return, for each tenant, the first waiting job of every key that no started job holds."""
        lookup = "SELECT tenant, ordering_key, " + self.lowest_sequence + _FIRST_OF_KEYS
        first = await _combined(session, [(lookup, pair) for pair in keys])
        started = await _combined(session, [(_STARTED_KEYS, pair) for pair in keys])
        held = {(row["tenant"], row["active_key"]) for row in started}
        heads: dict[str, list[int]] = {}
        for row in first:
            if (row["tenant"], row["ordering_key"]) not in held:
                heads.setdefault(row["tenant"], []).append(row["first_waiting"])
        return heads


def _search(row: Row, work: WorkFilter, wanted: int) -> _Search:
    most = work.lanes[Lane(row["lane"])]
    limits = (most.cpu_millicores, most.memory_mib, most.processes)
    return _Search(tenant=row["tenant"], scope=(row["lane"], row["tenant"], *limits), wanted=wanted)


def _page(search: _Search, eligible: str, kinds: tuple[object, ...]) -> _Part:
    if search.keys:
        values = (*search.scope, *kinds, tuple(sorted(search.keys)), search.page)
        return eligible + _WITHOUT_KEYS + _MOST_URGENT, values
    return eligible + _MOST_URGENT, (*search.scope, *kinds, search.page)


async def _combined(session: Session, parts: Sequence[_Part]) -> list[Row]:
    """Run several SELECTs in as few statements as the number of values allows."""
    rows: list[Row] = []
    for batch in _batches(parts):
        sql = " UNION ALL ".join(part for part, _ in batch)
        rows += await session.rows(sql, *(value for _, values in batch for value in values))
    return rows


def _batches(parts: Sequence[_Part]) -> Iterator[list[_Part]]:
    batch: list[_Part] = []
    bound = 0
    for part in parts:
        size = sum(len(value) if isinstance(value, tuple) else 1 for value in part[1])
        if batch and bound + size > MAX_PARAMETERS:
            yield batch
            batch, bound = [], 0
        batch.append(part)
        bound += size
    if batch:
        yield batch


def _candidate(row: Row) -> Candidate:
    return Candidate(
        job_id=row["id"],
        sequence=row["sequence"],
        tenant=tenant_name(row["tenant"]),
        lane=Lane(row["lane"]),
        demand=demand(row),
        ready_at=from_micros(row["due_at"]),
        priority=row["priority"],
        ordering_key=row["ordering_key"],
        last_attempt=row["attempts"] + 1 >= row["attempt_limit"],
    )
