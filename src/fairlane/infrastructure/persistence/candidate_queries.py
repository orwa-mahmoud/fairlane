"""Finds a few startable jobs of each tenant without reading the whole backlog.

Asking for every waiting job whether an earlier one of its ordering key exists would make a round
grow with the length of a conversation. Instead each key is looked up once: a page of the most
urgent jobs names some keys, the first waiting job of each key is its only candidate, and the next
page leaves those keys out.
"""

from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from math import ceil
from typing import ClassVar, Final, override

from fairlane.domain.jobs.entities import MAX_PRIORITY, JobState
from fairlane.domain.jobs.ports import LARGEST_GROUP, WorkFilter
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.tenants import Scope
from fairlane.infrastructure.persistence.schema import from_micros
from fairlane.infrastructure.persistence.sql_base import (
    Row,
    Session,
    SqlBase,
    demand,
    tenant_name,
    tenant_value,
)

JOBS_PER_TENANT: Final = 8
"""The fewest candidates looked for per tenant and lane. The oldest job is always considered as
well."""
LATER_PAGE: Final = 64
"""The fewest waiting jobs read at once when the first few were held up by their keys."""
MOST_KEYS: Final = 100
"""Ordering keys that later pages leave out by name. With more, the database compares each job."""
MAX_PARAMETERS: Final = 2000
"""Values bound per statement. SQL Server accepts 2,100."""
MAX_PARTS: Final = 500
"""SELECTs combined into one statement. SQLite accepts no more."""

_COLUMNS: Final = (
    "SELECT * FROM (SELECT j.id, j.sequence, j.tenant, j.kind, j.payload_version, j.lane,"
    " j.priority, j.due_at, j.cpu_millicores, j.memory_mib, j.processes, j.ordering_key,"
    " j.active_key, j.attempts, j.attempt_limit"
)
_JOBS: Final = " FROM fairlane_jobs j"
_IN_LANE: Final = " WHERE j.state = 'waiting' AND j.lane = ?"
_OF_TENANT: Final = " AND j.tenant = ?"
_WITHOUT_TENANTS: Final = " AND j.tenant NOT IN (?)"
_WITHOUT_KEYS: Final = " AND (j.ordering_key IS NULL OR j.tenant <> ? OR j.ordering_key NOT IN (?))"
_FIRST_OF_FREE_KEY: Final = (
    " AND (j.ordering_key IS NULL OR j.active_key IS NOT NULL OR NOT EXISTS"
    " (SELECT 1 FROM fairlane_jobs h WHERE h.tenant = j.tenant AND h.active_key = j.ordering_key)"
    " AND NOT EXISTS (SELECT 1 FROM fairlane_jobs e WHERE e.tenant = j.tenant"
    " AND e.ordering_key = j.ordering_key AND e.state = 'waiting' AND e.sequence < j.sequence))"
)
"""The condition for a job that its key lets start, whichever keys were looked up."""
_MOST_URGENT: Final = " ORDER BY j.priority DESC, j.sequence LIMIT ?) bounded"
_OLDEST: Final = " ORDER BY j.sequence LIMIT ?) bounded"
_FIRST: Final = (
    " AND j.priority <= ? ORDER BY j.priority DESC, j.due_at, j.sequence LIMIT ?) bounded"
)
_LOWEST: Final = (
    ", (SELECT l.priority FROM fairlane_jobs l WHERE l.state = 'waiting' AND l.lane = ?"
    " ORDER BY l.priority LIMIT ?) AS lowest"
)
"""The lowest priority in use. For a minimum MySQL would read every waiting job of the lane."""
_THESE: Final = " AND j.sequence IN (?)) bounded"
_FIRST_OF_KEYS: Final = (
    " AS first_waiting FROM fairlane_jobs"
    " WHERE tenant = ? AND ordering_key IN (?) AND state = 'waiting' GROUP BY tenant, ordering_key"
)
_STARTED_KEYS: Final = (
    "SELECT tenant, active_key, state, sequence FROM fairlane_jobs"
    " WHERE tenant = ? AND active_key IN (?)"
)

type _Part = tuple[str, tuple[object, ...]]
"""One SELECT of a combined statement, with its values."""
type _Kinds = Sequence[tuple[str, int]]


@dataclass(slots=True, kw_only=True)
class _Search:
    """The candidates found so far of one lane, for one group of kinds."""

    lane: str
    tenant: str | None = None
    """The tenant whose jobs are looked for, or None for those of all tenants."""
    kinds: _Kinds
    handled: _Part
    """The condition for a job of one of these kinds."""
    wanted: int
    """How many candidates are enough."""
    found: dict[int, Row] = field(default_factory=dict)
    keys: dict[str, set[str]] = field(default_factory=dict)
    """The ordering keys that have been looked up, by tenant."""
    passed_over: tuple[str, ...] = ()
    """Tenants whose jobs are left out when those of all tenants are looked for."""
    finished: bool = False
    cut: bool = False
    """Whether more jobs may be waiting than were read."""

    @property
    def scope(self) -> _Part:
        """The condition for the jobs this search may find."""
        handled, kinds = self.handled
        if self.tenant is None:
            text, values = _IN_LANE + handled, (self.lane, *kinds)
            if not self.passed_over:
                return text, values
            return text + _WITHOUT_TENANTS, (*values, self.passed_over)
        return _IN_LANE + _OF_TENANT + handled, (self.lane, self.tenant, *kinds)

    def pages(self, hint: str) -> list[_Part]:
        """Return the reads of the next page."""
        raise NotImplementedError

    def turn(self, rows: Sequence[Row]) -> None:
        """Decide after a page, whose keys have been looked up, whether another one is needed."""
        raise NotImplementedError

    def candidates(self) -> list[Row]:
        raise NotImplementedError

    def these(self, sequences: Iterable[int]) -> _Part:
        where, values = self.scope
        return _COLUMNS + _JOBS + where + _THESE, (*values, tuple(sequences))

    def take(self, rows: Sequence[Row]) -> dict[str, set[str]]:
        """Keep the jobs on a page that need no key looked up, and return the new keys on it."""
        self.keep(
            row for row in rows if row["ordering_key"] is None or row["active_key"] is not None
        )
        new: dict[str, set[str]] = {}
        for row in self.mine(rows):
            key, tenant = row["ordering_key"], row["tenant"]
            if key is not None and key not in self.keys.get(tenant, ()):
                new.setdefault(tenant, set()).add(key)
        for tenant, keys in new.items():
            self.keys.setdefault(tenant, set()).update(keys)
        return new

    def keep(self, rows: Iterable[Row]) -> None:
        self.found |= {row["sequence"]: row for row in self.mine(rows)}

    def mine(self, rows: Iterable[Row]) -> list[Row]:
        return [
            row
            for row in rows
            if row["lane"] == self.lane
            and self.tenant in (None, row["tenant"])
            and (row["kind"], row["payload_version"]) in self.kinds
        ]

    @property
    def page(self) -> int:
        return max(LATER_PAGE, self.wanted) if self.keys else self.wanted

    def _without_keys(self) -> _Part:
        """The condition for a job that the keys looked up so far do not hold back."""
        if sum(map(len, self.keys.values())) >= MOST_KEYS:
            return _FIRST_OF_FREE_KEY, ()
        text = _WITHOUT_KEYS * len(self.keys)
        pairs = ((tenant, tuple(sorted(keys))) for tenant, keys in self.keys.items())
        return text, tuple(value for pair in pairs for value in pair)


@dataclass(slots=True, kw_only=True)
class _OfTenant(_Search):
    """The most urgent jobs of one tenant, for tenants that take turns."""

    tenant: str
    asked: int = 0

    @override
    def pages(self, hint: str) -> list[_Part]:
        where, values = self.scope
        keys, excluded = self._without_keys()
        first_page, self.asked = not self.asked, self.page
        text = _COLUMNS + _JOBS + where + keys + _MOST_URGENT
        pages: list[_Part] = [(text, (*values, *excluded, self.asked))]
        if first_page:
            pages.append((_COLUMNS + _JOBS + hint + where + _OLDEST, (*values, 1)))
        return pages

    @override
    def turn(self, rows: Sequence[Row]) -> None:
        # The oldest job is on the first page twice when it is urgent too.
        self.cut = len({row["sequence"] for row in self.mine(rows)}) >= self.asked
        self.finished = not self.cut or len(self.found) >= self.wanted

    @override
    def candidates(self) -> list[Row]:
        """Keep the most urgent jobs and the oldest one, which its priority could hide."""
        by_age = sorted(self.found.values(), key=lambda row: row["sequence"])
        urgent = sorted(by_age, key=lambda row: -row["priority"])[: self.wanted]
        return urgent + [row for row in by_age[:1] if row not in urgent]


@dataclass(slots=True, kw_only=True)
class _FirstIn(_Search):
    """The jobs of a lane that have waited longest, for each priority in use.

    Waiting raises a job's priority, so the first job in line can have any of them.
    """

    highest: int = MAX_PRIORITY
    """Every job with a higher priority than this has been considered."""
    asked: int = 0

    @override
    def pages(self, hint: str) -> list[_Part]:
        where, values = self.scope
        keys, excluded = self._without_keys()
        self.asked = self.page
        text = _COLUMNS + _LOWEST + _JOBS + where + keys + _FIRST
        return [(text, (self.lane, 1, *values, *excluded, self.highest, self.asked))]

    @override
    def turn(self, rows: Sequence[Row]) -> None:
        page = self.mine(rows)
        if len(page) < self.asked:
            self.finished = True
            return
        last = min(page, key=lambda row: row["priority"])
        self.highest = last["priority"]
        if Counter(row["priority"] for row in self.found.values())[self.highest] >= self.wanted:
            self.cut = True
            self.finished = self.highest <= last["lowest"]
            self.highest -= 1

    @override
    def candidates(self) -> list[Row]:
        return list(self.found.values())


class CandidateQueries(SqlBase):
    """Reads the jobs a worker chooses from."""

    oldest_job_hint: ClassVar[str] = ""
    """Follows the table name when the oldest job is looked for, if a database needs telling to
    use the index for it."""
    lowest_sequence: ClassVar[str] = "MIN(sequence)"
    """The first waiting job of an ordering key, written so that the index answers it."""
    kind_is_one_of: ClassVar[str] = "j.kind IN (?)"
    """The condition for a job whose kind is in a list."""

    async def _candidates(
        self, session: Session, work: WorkFilter, tenants: Sequence[Row], room: int
    ) -> tuple[list[Candidate], frozenset[Scope]]:
        """Find the most urgent jobs of each tenant, and tell which of them have no more."""
        # Together the tenants fill the room. If some have too few jobs, the next round goes on.
        wanted = max(JOBS_PER_TENANT, ceil(min(room, LARGEST_GROUP) / max(1, len(tenants))))
        parts = [
            (row, tuple(kinds))
            for row in tenants
            for kinds in work.kinds_of(tenant_name(row["tenant"]), row["lane"])
        ]
        # Most tenants share their kinds, so each condition is built once.
        handled = {kinds: self._handled(kinds) for kinds in {kinds for _, kinds in parts}}
        searches = [
            _OfTenant(
                lane=row["lane"],
                tenant=row["tenant"],
                kinds=kinds,
                handled=handled[kinds],
                wanted=wanted,
            )
            for row, kinds in parts
        ]
        candidates = await self._find(session, searches)
        more = {(search.tenant, search.lane) for search in searches if search.cut}
        looked_at = {(row["tenant"], row["lane"]) for row in tenants}
        read_out = frozenset((tenant_name(tenant), lane) for tenant, lane in looked_at - more)
        return candidates, read_out

    async def _first_in(
        self, session: Session, work: WorkFilter, room: int
    ) -> tuple[list[Candidate], bool]:
        """Find the jobs that come first over all tenants, and tell whether there may be more."""
        wanted = max(JOBS_PER_TENANT, min(room, LARGEST_GROUP))
        groups = [(kinds, self._handled(kinds)) for kinds in work.kinds]
        searches = [
            _FirstIn(
                lane=lane,
                kinds=kinds,
                handled=handled,
                wanted=wanted,
                passed_over=passed_over(work, lane),
            )
            for lane in work.lanes
            for kinds, handled in groups
        ]
        candidates = await self._find(session, searches)
        return candidates, any(search.cut for search in searches)

    def _handled(self, kinds: _Kinds) -> _Part:
        """Return the condition for a job of one of these kinds.

        Most kinds share a payload version, so this is one list of names, or a few. A pair of
        conditions for each kind would be compared one after another with every job.
        """
        by_version: dict[int, list[str]] = {}
        for kind, version in kinds:
            by_version.setdefault(version, []).append(kind)
        one_version = "j.payload_version = ? AND " + self.kind_is_one_of
        text = " AND (" + " OR ".join([one_version] * len(by_version)) + ")"
        values = ((version, self._names(names)) for version, names in by_version.items())
        return text, tuple(value for pair in values for value in pair)

    def _names(self, names: Sequence[str]) -> object:
        """Return the value that ``kind_is_one_of`` takes."""
        return tuple(names)

    async def _find(self, session: Session, searches: Sequence[_Search]) -> list[Candidate]:
        while open_searches := [search for search in searches if not search.finished]:
            hint = self.oldest_job_hint
            pages = [page for search in open_searches for page in search.pages(hint)]
            rows = await _combined(session, pages)
            await self._follow_keys(session, open_searches, rows)
            for search in open_searches:
                search.turn(rows)
        return [_candidate(row) for search in searches for row in search.candidates()]

    async def _follow_keys(
        self, session: Session, searches: Sequence[_Search], rows: Sequence[Row]
    ) -> None:
        """Take the jobs on a page that may start, and the first job of every new key."""
        new = [(search, search.take(rows)) for search in searches]
        pairs = [(t, tuple(keys)) for _, found in new for t, keys in found.items()]
        heads = await self._next_of_keys(session, pairs)
        # A key's next job may be in another lane or need another worker, so it is checked again.
        wanted = []
        for search, found in new:
            if first := [head for tenant in found for head in heads.get(tenant, ())]:
                wanted.append(search.these(first))
        startable = await _combined(session, wanted)
        for search in searches:
            search.keep(startable)

    async def _next_of_keys(
        self, session: Session, keys: Sequence[tuple[str, tuple[str, ...]]]
    ) -> dict[str, list[int]]:
        """Return, for each tenant, the only job of every key that may start, if there is one.

        A started job holds its key until it ends. While it waits to run again it goes first, and
        otherwise the first waiting job does.
        """
        lookup = "SELECT tenant, ordering_key, " + self.lowest_sequence + _FIRST_OF_KEYS
        first = await _combined(session, [(lookup, pair) for pair in keys])
        started = await _combined(session, [(_STARTED_KEYS, pair) for pair in keys])
        held = {(row["tenant"], row["active_key"]): row for row in started}
        heads: dict[str, list[int]] = {}
        for row in first:
            holder = held.get((row["tenant"], row["ordering_key"]))
            if holder is None:
                heads.setdefault(row["tenant"], []).append(row["first_waiting"])
            elif holder["state"] == JobState.WAITING:
                heads.setdefault(row["tenant"], []).append(holder["sequence"])
        return heads


def passed_over(work: WorkFilter, lane: str) -> tuple[str, ...]:
    """Return the tenant column of those that may start nothing in a lane."""
    return tuple(sorted(tenant_value(tenant) for tenant in work.passed_over(lane)))


async def _combined(session: Session, parts: Sequence[_Part]) -> list[Row]:
    """Run several SELECTs in as few statements as the limits of the databases allow."""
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
        if batch and (bound + size > MAX_PARAMETERS or len(batch) == MAX_PARTS):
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
        kind=row["kind"],
        payload_version=row["payload_version"],
        lane=row["lane"],
        demand=demand(row),
        ready_at=from_micros(row["due_at"]),
        priority=row["priority"],
        ordering_key=row["ordering_key"],
        last_attempt=row["attempts"] + 1 >= row["attempt_limit"],
    )
