"""What the rest of Fairlane needs from a database."""

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from fairlane.domain.bridges.events import EventStore
from fairlane.domain.bridges.refusals import RefusedMessageStore
from fairlane.domain.jobs.activity import Activity
from fairlane.domain.jobs.changes import ChangeFinder
from fairlane.domain.jobs.entities import (
    MAX_KEY_LENGTH,
    All,
    HistoryEntry,
    Job,
    JobState,
    JobSubmission,
    Progress,
    Resolution,
    chosen,
    job_id_text,
    require_zone,
    validate_name,
    validate_owner,
    validate_tenant,
)
from fairlane.domain.jobs.operations import Operation
from fairlane.domain.jobs.policies import SETTLED
from fairlane.domain.jobs.retention import RetentionStore, TenantDeletion
from fairlane.domain.schedules.ports import ScheduleStore
from fairlane.domain.scheduling.ports import Candidate
from fairlane.domain.scheduling.resources import Resources
from fairlane.domain.scheduling.tenants import Scope, TenantRule
from fairlane.domain.tenant_guard import TenantGuard
from fairlane.domain.workers import WorkerStore
from fairlane.errors import InvalidJobError

LARGEST_PAGE = 500
LARGEST_GROUP = 500
"""The most jobs that one claim or one settlement takes."""
JOBS_ORDERED = 10_000
"""The most jobs that a list counts, orders and has pages for."""
JOBS_SEARCHED_AT_ONCE = 50_000
"""How many jobs one step of a search looks at, when no index finds the kind or the error."""


def validate_limit(limit: int) -> None:
    """Refuse a page that is empty or too large to read at once."""
    if not 1 <= limit <= LARGEST_PAGE:
        raise InvalidJobError(f"A page holds from 1 to {LARGEST_PAGE} rows.")


type Clock = Callable[[], datetime]


@dataclass(frozen=True, slots=True, kw_only=True)
class Submitted:
    """The job a submission led to."""

    job_id: str
    """Identifies the job."""
    replayed: bool
    """True when an earlier submission with the same idempotency key created the job."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RunNow:
    """What became of a request to run a delayed job now."""

    job: Job
    """The job as it is after the request."""
    changed: bool
    """False when the job's time had come already, so that there was nothing to do."""

    @property
    def summary(self) -> str:
        """The answer as a sentence."""
        if self.changed:
            return "The job starts as soon as there is room."
        if self.job.state is JobState.RUNNING:
            return "Nothing changed. The job has already started."
        if self.job.state in SETTLED:
            return "Nothing changed. The job has already ended."
        return "Nothing changed. The job is already waiting to start."


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkFilter:
    """The jobs one worker could run."""

    lanes: Sequence[str]
    """The lanes it serves."""
    kinds: Sequence[Sequence[tuple[str, int]]]
    """The job kinds and payload versions it runs, in groups.

    Each group is looked up on its own, so a long line of one hides nothing of another."""
    held: Mapping[Scope, Collection[tuple[str, int]]] = field(default_factory=dict)
    """The kinds that the rule of a tenant lets it start no more of in a lane. They are left out,
    so that they hide nothing of the other tenants."""
    by_tenant: bool = False
    """Whether tenants take turns. Otherwise the jobs that come first are found over all tenants.
    """

    def kinds_of(self, tenant: str | None, lane: str) -> Sequence[Sequence[tuple[str, int]]]:
        """Return the groups of kinds to look for among the jobs of one tenant."""
        held = self.held.get((tenant, lane))
        if not held:
            return self.kinds
        groups = [[kind for kind in group if kind not in held] for group in self.kinds]
        return [group for group in groups if group]

    def passed_over(self, lane: str) -> Sequence[str | None]:
        """Return the tenants that may start nothing in a lane."""
        return [t for t, held_in in self.held if held_in == lane and not self.kinds_of(t, lane)]


@dataclass(frozen=True, slots=True, kw_only=True)
class ReadyWork:
    """A bounded view of the queue for one scheduling round."""

    now: datetime
    candidates: Sequence[Candidate]
    running: Mapping[Scope, Resources]
    """What the running jobs of each tenant and lane count, on all workers together."""
    last_started: Mapping[Scope, datetime]
    next_due_at: datetime | None
    """When the next delayed job becomes ready, if any is stored."""
    cut: bool = False
    """Whether jobs of tenants that do not appear may be waiting as well."""
    read_out: Collection[Scope] = ()
    """The tenants and lanes in which no other job is left to find."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Settlement:
    """How an attempt ended and what the job becomes."""

    state: JobState
    result: str | None = field(default=None, repr=False)
    error: str | None = None
    error_code: str | None = None
    message: str | None = field(default=None, repr=False)
    """The text of the error, when it may hold private data and the worker keeps it."""
    progress: Progress | None = None
    """The last progress of the attempt. None keeps what is stored."""
    retry_after_seconds: float = 0.0
    """The wait before the next attempt of a job that becomes retrying."""


@dataclass(frozen=True, slots=True, kw_only=True)
class OperatorAction:
    """Who changed a job by hand, and why."""

    actor: str
    reason: str | None = None

    def __post_init__(self) -> None:
        validate_name("actor", self.actor)
        if self.reason is not None:
            validate_name("reason", self.reason, limit=MAX_KEY_LENGTH)


@dataclass(frozen=True, slots=True, kw_only=True)
class Step:
    """A named part of a job that is remembered across attempts."""

    done: bool
    result: str | None = field(default=None, repr=False)


def validate_period(since: datetime | None, until: datetime | None) -> None:
    """Refuse a time that does not say which time zone it is in."""
    for name, moment in (("since", since), ("until", until)):
        if moment is not None:
            require_zone(name, moment)


@dataclass(frozen=True, slots=True, kw_only=True)
class JobQuery:
    """One page of the jobs of a tenant, of no tenant or of ALL, newest first."""

    tenant: str | All | None = None
    owner: str | None = None
    """Only the jobs of this owner. None given means those of every owner, and of none."""
    states: Sequence[JobState] = ()
    """The wanted states. None given means all of them."""
    kind: str | None = None
    error: str | None = None
    """Only jobs whose latest error starts with this text."""
    error_code: str | None = None
    """Only jobs whose latest error has exactly this code."""
    job_id: str | None = None
    """Only this job, for somebody who has its id and not its tenant."""
    before: int | None = None
    """Only jobs with a smaller sequence number, to read the page after this one."""
    after: int | None = None
    """Only jobs with a larger sequence number, to search a long list in steps."""
    since: datetime | None = None
    """Only jobs that were submitted at this time or later."""
    until: datetime | None = None
    """Only jobs that were submitted before this time."""
    limit: int = 50

    def __post_init__(self) -> None:
        if isinstance(self.states, str):
            raise InvalidJobError(f"states must be a list, such as [{self.states!r}].")
        states = tuple(chosen("Each of states", state, JobState) for state in self.states or ())
        object.__setattr__(self, "states", states)
        if self.job_id is not None:
            object.__setattr__(self, "job_id", job_id_text(self.job_id))
        validate_period(self.since, self.until)
        if not isinstance(self.tenant, All):
            validate_tenant(self.tenant)
        validate_owner(self.owner)
        validate_limit(self.limit)

    @property
    def without_index(self) -> bool:
        """Whether it asks for something that is only found by looking at one job after another."""
        return any(each is not None for each in (self.kind, self.error, self.error_code))


class JobSort(StrEnum):
    """What a list of jobs is ordered by."""

    SUBMITTED = "submitted"
    """When the job was submitted."""
    STATE = "state"
    """The state, in the order in which a job goes through them."""
    KIND = "kind"
    """The name of the kind."""
    TENANT = "tenant"
    """The tenant. Jobs without one are last."""
    OWNER = "owner"
    """The owner. Jobs without one are last."""
    ATTEMPTS = "attempts"
    """How often the job was started."""
    TIME = "time"
    """When a finished job ended, a running one started and any other one is due."""


@dataclass(frozen=True, slots=True, kw_only=True)
class PageQuery:
    """One numbered page of a list."""

    jobs: JobQuery
    sort: JobSort = JobSort.SUBMITTED
    descending: bool = True
    page: int = 1

    def __post_init__(self) -> None:
        object.__setattr__(self, "sort", chosen("sort", self.sort, JobSort))
        if self.page < 1:
            raise InvalidJobError("The first page is number 1.")


@dataclass(frozen=True, slots=True, kw_only=True)
class JobPage:
    """Some jobs of a list, and how long the list is."""

    jobs: Sequence[Job]
    """The jobs of this page, in the order you chose."""
    total: int
    """How many jobs the list has, up to 10,000."""
    more: bool
    """There are more jobs than ``total``. An order other than the submission then covers the
    newest 10,000 only. Choose a shorter time to see others."""
    searched_to: datetime | None = None
    """Where a search for a kind, an error or its code goes on, when it did not look at every job.
    Give it as ``until`` when the newest jobs come first, and as ``since`` when the oldest do."""


@dataclass(frozen=True, slots=True, kw_only=True)
class EndedAttempt:
    """One ended attempt, with the kind and lane of its job and nothing of its tenant."""

    kind: str
    lane: str
    started_at: datetime
    ended_at: datetime
    due_at: datetime
    demand: Resources


@dataclass(frozen=True, slots=True, kw_only=True)
class DueJob:
    """One job whose time has come and that no worker has started."""

    kind: str
    lane: str
    due_at: datetime
    demand: Resources


@dataclass(frozen=True, slots=True, kw_only=True)
class PoolUsage:
    """How busy this process's database connections are."""

    size: int
    in_use: int
    waiting: int
    """Callers that wait for a connection now."""
    most_in_use: int = 0
    lent: int = 0
    """How often a connection was borrowed so far."""
    lent_seconds: float = 0.0
    """How long connections were borrowed in total."""


class JobStore(
    ScheduleStore, RetentionStore, WorkerStore, EventStore, RefusedMessageStore, Protocol
):
    """Durable job storage. Each call is one short transaction unless a connection is given."""

    async def migrate(self, guard: TenantGuard | None = None) -> None:
        """Create or upgrade the tables. Safe to run from several processes at once.

        ``guard`` also guards the rows of each tenant for one more database user. Users that are
        guarded already stay so, on new tables too.
        """
        ...

    async def check_schema(self) -> None:
        """Raise ``SchemaError`` unless this release can work with the tables."""
        ...

    async def enqueue(
        self,
        submission: JobSubmission,
        *,
        connection: object | None = None,
        wait_for_key: bool = True,
    ) -> Submitted:
        """Store a job, or find the one its idempotency key already created.

        Without ``wait_for_key`` it raises ``IdempotencyKeyBusyError`` while another open
        transaction is saving the key.

        With ``connection`` the writes join the caller's open transaction. The caller commits or
        rolls back, and the store does neither.
        """
        ...

    async def get(self, job_id: str, *, tenant: str | None) -> Job | None: ...

    async def is_due(self, job: Job) -> bool:
        """Tell whether the job's time has come, by the clock of the database."""
        ...

    async def find(self, kind: str, idempotency_key: str, *, tenant: str | None) -> Job | None:
        """Read the job a repeated submission with this key would return."""
        ...

    async def jobs(self, query: JobQuery) -> Sequence[Job]: ...

    async def page(self, wanted: PageQuery) -> JobPage: ...

    async def span(
        self, since: datetime | None, until: datetime | None, *, tenant: str | All | None
    ) -> tuple[int, int]:
        """Return two sequence numbers. The jobs submitted in this time are between them."""
        ...

    async def counts(
        self,
        *,
        tenant: str | All | None,
        owner: str | None,
        since: datetime | None = None,
        until: datetime | None = None,
        stop_at: int | None,
    ) -> Mapping[JobState, int]:
        """Count the jobs in every state, each up to ``stop_at`` of them."""
        ...

    async def activity(
        self, *, tenant: str | All | None, owner: str | None, stop_at: int
    ) -> Sequence[Activity]:
        """Count the jobs that ended in each period of the last hour, oldest first.

        Each number stops at ``stop_at``.
        """
        ...

    async def clock_now(self) -> datetime:
        """Return the database's time, which job times are compared with."""
        ...

    async def ended_attempts(self, *, since: datetime, limit: int) -> Sequence[EndedAttempt]:
        """Read ended attempts since ``since``, newest first, at most ``limit`` of them.

        Each row names the kind and the lane. It holds no tenant, job id or payload.
        """
        ...

    async def due_waiting(self, *, limit: int) -> Sequence[DueJob]:
        """Read jobs whose time has come and that still wait, oldest first, at most ``limit``."""
        ...

    async def blocker(self, job: Job) -> Job | None:
        """Return the job that must finish before ``job`` because they share an ordering key."""
        ...

    async def running_of(self, tenant: str | None) -> Mapping[str, Resources]:
        """Return what the running jobs of a tenant count in each lane, on all workers."""
        ...

    def pool_usage(self) -> PoolUsage: ...

    async def ready(self, work: WorkFilter, *, room: int = 1) -> ReadyWork:
        """Read candidates from many tenants without scanning the whole backlog.

        ``room`` is how many jobs the worker could start. One tenant alone can fill it.

        Jobs whose due time has passed become waiting first. Of the jobs that share an ordering
        key only the one whose turn it is appears.
        """
        ...

    async def claim(
        self,
        job_ids: Sequence[str],
        *,
        owner: str,
        lease_seconds: float,
        rules: Mapping[str | None, TenantRule] | None = None,
        sizes: Mapping[str, Resources] | None = None,
        ended: Collection[str] = (),
    ) -> Mapping[str, Job]:
        """Start an attempt of each job in one write. Jobs missing from the answer did not start.

        State, ordering and the limits in ``rules`` are checked again in the claiming transaction,
        so candidates chosen from an old view are safe to claim. A job that may no longer start does
        not keep the others from starting. Where a tenant has room for some of its jobs only, the
        first of them in ``job_ids`` start.

        ``rules`` holds what each tenant gets. One that is not listed has no limit.

        ``sizes`` names the CPU and memory of jobs that were stored with other numbers. They are
        stored with the start, so that every worker counts the same for a running job.

        ``ended`` names jobs of this owner whose work is over while their outcome is being
        stored. They leave room under the limits, because the limits are about work in progress.
        """
        ...

    async def renew(self, jobs: Sequence[Job], *, lease_seconds: float) -> Mapping[str, Job]:
        """Extend leases that are still valid. Jobs missing from the answer are lost."""
        ...

    async def settle(self, endings: Sequence[tuple[Job, Settlement]]) -> Mapping[str, JobState]:
        """Record how attempts ended, in one write, and return the state of each job by its id.

        A job that was to run again is cancelled instead when someone asked for that. A job
        missing from the answer was lost, and nothing about it was changed.
        """
        ...

    async def save_progress(self, reports: Sequence[tuple[Job, Progress]]) -> None:
        """Store the progress of jobs one worker runs, in one write. Lost jobs are passed over."""
        ...

    async def reclaim(
        self, *, limit: int, report: Callable[[Job, JobState], None] | None = None
    ) -> Sequence[str]:
        """Take back jobs whose lease expired and return their ids.

        ``report`` is called with each job and the state it is in now, as soon as that is stored.
        So it hears of every job, also when the database fails at a later one.
        """
        ...

    async def cancel(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int | None = None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        """Cancel a job that no worker holds, or ask the worker that runs it to stop.

        With ``generation`` a job that changed since that was read is left alone.

        With ``connection`` this and the other operator actions join the caller's open
        transaction, as ``enqueue`` does. None of them then locks the row of a running job, not
        even to refuse it, because that would keep its worker from renewing its leases.
        Cancelling one raises ``JobRunningError``.
        """
        ...

    async def run_now(
        self,
        job_id: str,
        *,
        tenant: str | None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> RunNow:
        """Move the time of a delayed job to now. A job whose time has come stays as it is.

        The due time of its submission stays, because the handler may ask for it.
        """
        ...

    async def cancel_requests(self, owner: str) -> Sequence[str]:
        """Ids of the jobs ``owner`` is running that were asked to stop."""
        ...

    async def run_schedule(
        self,
        name: str,
        *,
        tenant: str | None,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Submitted:
        """Submit a schedule's job once, now. Its next run stays, and a paused one runs too."""
        ...

    async def retry(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        """Give a failed job new attempts, unless it changed since ``generation`` was read."""
        ...

    async def resolve(
        self,
        job_id: str,
        *,
        tenant: str | None,
        generation: int,
        resolution: Resolution,
        action: OperatorAction,
        connection: object | None = None,
    ) -> Job:
        """Settle an uncertain job, unless it changed since ``generation`` was read."""
        ...

    async def preview_tenant_deletion(self, tenant: str) -> TenantDeletion:
        """Count what ``delete_tenant`` would delete now."""
        ...

    async def delete_tenant(self, tenant: str, *, action: OperatorAction) -> TenantDeletion:
        """Delete all rows of a tenant in small transactions. Repeating it finishes the work.

        Jobs that a worker runs are asked to stop and stay, with their history and keys.
        """
        ...

    async def history(
        self, job_id: str, *, tenant: str | None, connection: object | None = None
    ) -> Sequence[HistoryEntry]:
        """Ended attempts and operator actions, oldest first.

        With ``connection`` it includes what the caller's transaction has not committed yet.
        """
        ...

    def change_finder(self) -> ChangeFinder:
        """Return a finder of changed jobs. It holds no connection between its calls."""
        ...

    async def step(self, job: Job, name: str) -> Step | None:
        """Read a step of this job, whichever attempt left it."""
        ...

    async def start_step(self, job: Job, name: str) -> None:
        """Record durably that an unrepeatable step is about to act."""
        ...

    async def finish_step(self, job: Job, name: str, result: str) -> None: ...

    async def clear_step(self, job: Job, name: str) -> None:
        """Forget a started step that is known to have had no effect."""
        ...

    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
    ) -> ResultT:
        """Run an application's operation in one short transaction of its own."""
        ...

    async def finish[ResultT](
        self,
        job: Job,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        *,
        settlement: Callable[[ResultT], Settlement],
    ) -> ResultT:
        """Run an application's operation and end a job as succeeded, in one transaction.

        Raises ``LeaseLostError``, and keeps nothing of the operation, when the job was lost.
        """
        ...

    async def listen(self, wake: Callable[[], None]) -> None:
        """Call ``wake`` when the database reports new work, until cancelled.

        A wake is only a hint: it may be missed or repeated. Returns at once when the database
        cannot report anything.
        """
        ...

    async def close(self) -> None:
        """Close connections the store opened. A pool it was given stays open."""
        ...
