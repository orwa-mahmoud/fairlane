"""Job storage in PostgreSQL.

Every transaction the store owns runs at read committed, where each statement sees what other
workers have committed so far. Claims skip jobs that another worker is claiming. New work is
announced with NOTIFY inside the submitting transaction, so PostgreSQL delivers it on commit and
drops it on rollback.
"""

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Collection, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager, contextmanager
from functools import partial
from inspect import isawaitable
from typing import Any, Final, cast, override

import asyncpg
from asyncpg.pool import PoolConnectionProxy

from fairlane import _jitter
from fairlane.domain.jobs.entities import ALL, All, Job, JobEvent, JobState, JobSubmission
from fairlane.domain.jobs.operations import Access, Operation
from fairlane.domain.jobs.ports import Clock, Settlement, WorkFilter
from fairlane.domain.tenant_guard import TenantGuard
from fairlane.errors import (
    ConfigurationError,
    DuplicateRowError,
    FairlaneError,
    IdempotencyKeyBusyError,
    StoreBusyError,
    StoreConflictError,
    StoreError,
)
from fairlane.infrastructure.persistence.candidate_queries import passed_over
from fairlane.infrastructure.persistence.claim_queries import STARTED, TENANTS_PER_ROUND
from fairlane.infrastructure.persistence.gate import CLOSED_POOL, ConnectionGate, OneLoop
from fairlane.infrastructure.persistence.locking import (
    FREE_ROWS,
    claimable_jobs,
    due_jobs,
    held_jobs,
    limited_tenants,
    lost_job,
)
from fairlane.infrastructure.persistence.postgres_guard import keep_guards, settings_to_name
from fairlane.infrastructure.persistence.schema import TypeNames
from fairlane.infrastructure.persistence.silent_server import end_when_silent
from fairlane.infrastructure.persistence.sql_base import (
    KEY_WAIT_SECONDS,
    UNSAID,
    MissingTablesError,
    ReadOnlyServerError,
    Row,
    Session,
    Then,
    acting_for,
    acting_tenant,
    expand,
    micros,
    padded,
    tenant_value,
)
from fairlane.infrastructure.persistence.sql_store import (
    HISTORY,
    SqlStore,
    as_text,
)
from fairlane.infrastructure.persistence.sqlalchemy_connection import SharedDriver
from fairlane.infrastructure.persistence.stored_jobs import fence

type Connection = asyncpg.Connection[Any] | PoolConnectionProxy[Any]

_FAILURES: Final = (
    OSError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,  # For a moment, a connection that the server ended raises this.
)
"""What the driver raises when an operation or its connection fails."""

logger = logging.getLogger("fairlane.worker")

CHANNEL: Final = "fairlane_work"
LONGEST_RECONNECT_SECONDS: Final = 30.0
LISTENER_CHECK_SECONDS: Final = 30.0
_FEW_TENANTS: Final = (
    "SELECT t.tenant, t.lane, t.last_started_at FROM unnest(CAST(? AS TEXT[])) AS l (lane)"
    " CROSS JOIN LATERAL (WITH RECURSIVE found AS ("
    "(SELECT n.tenant, n.lane FROM"
    " (SELECT j.state, j.lane, j.tenant FROM fairlane_jobs j"
    " WHERE (j.state, j.lane) >= ('waiting', l.lane) ORDER BY j.state, j.lane, j.tenant LIMIT 1) n"
    " WHERE n.state = 'waiting' AND n.lane = l.lane)"
    " UNION ALL SELECT n.tenant, n.lane FROM found f CROSS JOIN LATERAL"
    " (SELECT j.state, j.lane, j.tenant FROM fairlane_jobs j"
    " WHERE (j.state, j.lane, j.tenant) > ('waiting', f.lane, f.tenant)"
    " ORDER BY j.state, j.lane, j.tenant LIMIT 1) n"
    " WHERE n.state = 'waiting' AND n.lane = f.lane)"
    " SELECT * FROM found LIMIT ?) f"
    " JOIN fairlane_tenants t ON t.tenant = f.tenant AND t.lane = f.lane"
)
"""Goes from one tenant with waiting jobs to the next, reading one entry of an index for each.

The next entry is compared as a whole and its lane is checked afterwards. With a condition on the
lane alone, PostgreSQL may walk through all jobs of the other lanes to learn that one is empty.
The walk starts at waiting because that name is last among the job states.
"""
_CLAIM: Final = "".join(
    (
        "WITH clock AS MATERIALIZED (SELECT {time} AS now), chosen AS MATERIALIZED ({chosen}),"
        " seen AS MATERIALIZED (SELECT tenant, lane FROM fairlane_tenants"
        " WHERE (tenant, lane) IN (SELECT tenant, lane FROM chosen)"
        " ORDER BY tenant, lane FOR UPDATE),"
        " turn AS (UPDATE fairlane_tenants t SET last_started_at = clock.now FROM seen, clock"
        " WHERE t.tenant = seen.tenant AND t.lane = seen.lane),"
        " started AS (UPDATE fairlane_jobs j SET ",
        STARTED.format(owner="?", expires_at="clock.now + ?", now="clock.now"),
        " FROM clock WHERE j.id IN (SELECT id FROM chosen) RETURNING j.id)"
        " SELECT chosen.* FROM chosen JOIN started ON started.id = chosen.id",
    )
)
"""Starts the chosen jobs and moves their tenants to the end of the line, in one statement.

Tenants are locked in one order, because each row stays locked until the end.
"""
_START_LOCKED: Final = _CLAIM.format(
    time=SqlStore.given_time, chosen="SELECT id, tenant, lane FROM fairlane_jobs WHERE id IN (?)"
)
"""The same for jobs that the transaction has locked already."""
_SUCCEED: Final = "".join(
    (
        "WITH ended AS (SELECT * FROM unnest(CAST(? AS TEXT[]), CAST(? AS TEXT[]),"
        " CAST(? AS INTEGER[]), CAST(? AS TEXT[]), CAST(? AS TEXT[]))"
        " AS e (id, owner, generation, result, progress)),"
        " held AS MATERIALIZED (SELECT e.* FROM ended e JOIN fairlane_jobs j ON j.id = e.id"
        " AND j.lease_owner = e.owner AND j.generation = e.generation"
        " ORDER BY j.sequence FOR UPDATE OF j),"
        " clock AS MATERIALIZED (SELECT {time} AS now FROM (SELECT COUNT(*) FROM held) locked),"
        " done AS (UPDATE fairlane_jobs j SET state = '",
        JobState.SUCCEEDED.value,
        "', result = h.result, error = NULL, error_code = NULL, finished_at = clock.now,"
        " active_key = NULL, lease_owner = NULL, lease_expires_at = NULL,"
        " progress = COALESCE(h.progress, j.progress)"
        " FROM held h CROSS JOIN clock WHERE j.id = h.id AND j.lease_expires_at > clock.now"
        " RETURNING j.id, j.tenant, j.generation, j.attempts, j.started_at, h.owner, clock.now) ",
        HISTORY,
        "SELECT id, tenant, now, '",
        JobEvent.SUCCEEDED.value,
        "', generation, attempts, owner, NULL, NULL, started_at FROM done RETURNING job_id",
    )
)
"""Ends attempts that succeeded and are still owned, in one statement.

It locks the jobs in the order in which every write to several of them does. The clock is read
when they are locked, so that time spent waiting counts.
"""
_SET_LOCK_TIMEOUT: Final = "SELECT set_config('lock_timeout', ?, true)"
"""Changes how long the current transaction waits for a lock, and no other one."""
_EXACT: Final = 'TEXT COLLATE "C"'
"""Text that compares by its exact characters."""
_MIGRATION_LOCK: Final = 0x666169726C616E65
"""The advisory lock held while the schema changes: "fairlane" in ASCII."""


class PostgresPool:
    """Opens an asyncpg pool on first use, or uses one the application owns.

    One connection of an own pool is reserved for lease renewal. With an application's pool
    Fairlane leaves one connection free for it, but the application can still take them all.
    """

    def __init__(
        self, url: str, *, size: int, wait_seconds: float, pool: "asyncpg.Pool[Any] | None" = None
    ) -> None:
        self._url = url
        self._wait_seconds = wait_seconds
        self._given = pool
        self._pool = pool
        self.gate = ConnectionGate(size if pool is None else pool.get_max_size())
        self._opening = asyncio.Lock()
        self._loop = OneLoop()
        self._closed = False
        self._changed: set[int] = set()
        """Server processes whose session an application's own code has used."""

    @asynccontextmanager
    async def lend(
        self, *, urgent: bool = False, to_application: bool = False
    ) -> AsyncIterator[Connection]:
        async with self.gate.enter(urgent=urgent):
            pool = await self._open()
            async with pool.acquire(timeout=self._wait_seconds) as connection:
                if to_application:
                    self._changed.add(connection.get_server_pid())
                try:
                    yield connection
                except ReadOnlyServerError:
                    await pool.expire_connections()
                    raise

    async def close(self) -> None:
        if self._given is not None:
            return
        self._closed = True
        if self._pool is not None:
            self._loop.check()
            await self._pool.close()

    async def connect(self, on_end: Callable[[], None]) -> "asyncpg.Connection[Any]":
        """Open a connection outside the pool, for listening."""
        self._loop.check()
        self._require_open()
        connection = await asyncpg.connect(self._url, timeout=self._wait_seconds)
        connection.add_termination_listener(lambda _: on_end())
        return connection

    async def _open(self) -> "asyncpg.Pool[Any]":
        self._loop.check()
        self._require_open()
        async with self._opening:
            self._require_open()
            if self._pool is None:
                pool = await asyncpg.create_pool(
                    self._url,
                    min_size=0,
                    max_size=self.gate.size,
                    timeout=self._wait_seconds,
                    server_settings={"lock_timeout": f"{int(self._wait_seconds * 1000)}ms"},
                    init=_limit_silence,
                    reset=self._reset,
                )
                if self._closed:
                    await pool.close()
                    raise StoreError(CLOSED_POOL)
                self._pool = pool
        pool = self._pool
        if pool is None or pool.is_closing():
            raise StoreError(CLOSED_POOL)
        return pool

    def _require_open(self) -> None:
        if self._closed:
            raise StoreError(CLOSED_POOL)

    async def _reset(self, connection: "asyncpg.Connection[Any]") -> None:
        """Clean a session that application code may have changed.

        Fairlane's own statements leave nothing behind, so they need no further round trip.
        """
        process = connection.get_server_pid()
        if process in self._changed:
            await connection.execute(connection.get_reset_query())
            self._changed.discard(process)


class PostgresStore(SqlStore):
    """Keeps jobs in a PostgreSQL database."""

    types = TypeNames(
        sequence="BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
        code=_EXACT,
        name=_EXACT,
        key=_EXACT,
        text="TEXT",
        number="INTEGER",
        instant="BIGINT",
        where_owned="WHERE owner IS NOT NULL",
    )
    # clock_timestamp moves during a transaction, so time spent waiting for a lock counts.
    paged = " OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"
    clock = "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::BIGINT"
    claimable_jobs = claimable_jobs(state="j.state || ''", lock=" FOR UPDATE OF j SKIP LOCKED")
    held_jobs = held_jobs(lock=" FOR UPDATE")
    due_jobs = due_jobs(lock=FREE_ROWS)
    lost_job = lost_job(lock=FREE_ROWS)
    free_tenants = limited_tenants(lock=FREE_ROWS)
    limited_tenants = limited_tenants(lock=" FOR UPDATE")
    # Adding zero keeps PostgreSQL from walking the whole table in order of its primary key, which
    # it prefers when it expects to meet a matching row soon.
    lowest_sequence = "MIN(sequence + 0)"
    # One array is one value, so the statement is the same for any number of kinds.
    kind_is_one_of = "j.kind = ANY(?)"
    sqlalchemy_driver = SharedDriver(
        "postgresql+asyncpg", in_transaction=lambda connection: connection.is_in_transaction()
    )

    can_guard = True

    def __init__(self, pool: PostgresPool, *, clock: Clock | None = None) -> None:
        super().__init__(clock)
        self._pool = pool
        self._to_name: tuple[str, ...] | None = None
        """The settings that have to name the tenant, once they are known."""

    @property
    @override
    def gate(self) -> ConnectionGate:
        return self._pool.gate

    @override
    async def close(self) -> None:
        await self._pool.close()

    @override
    async def operate[ResultT](
        self,
        operation: Operation[..., ResultT],
        arguments: Sequence[object],
        keywords: Mapping[str, object],
        *,
        then: Then[ResultT] | None = None,
    ) -> ResultT:
        async with (
            self._pool.lend(to_application=True) as connection,
            connection.transaction(
                isolation="read_committed", readonly=operation.access is Access.READ
            ),
        ):
            result = operation.function(connection, *arguments, **keywords)
            if not isawaitable(result):
                raise ConfigurationError(
                    f"Operation {operation.name!r} must be an async function on PostgreSQL."
                )
            value = cast("ResultT", await result)
            if then is not None:
                await then(_Session(connection), value)
            return value

    @override
    async def listen(self, wake: Callable[[], None]) -> None:
        """Hold one connection outside the pool and reconnect whenever it ends.

        Work committed while nobody listened is found by waking once after every connect.
        """
        failures = 0
        while True:
            ended = asyncio.Event()
            try:
                connection = await self._pool.connect(ended.set)
                try:
                    await connection.add_listener(CHANNEL, lambda *_: wake())
                    failures = 0
                    wake()
                    await _until_ended(connection, ended)
                finally:
                    connection.terminate()
            except _FAILURES:
                logger.warning("Lost the notification connection. Polling goes on.", exc_info=True)
            failures += 1
            longest = min(LONGEST_RECONNECT_SECONDS, 2.0 ** min(failures, 10))
            await asyncio.sleep(_jitter.between(0.1, longest))

    @override
    @asynccontextmanager
    async def _read(self) -> AsyncIterator[Session]:
        with _store_errors():
            async with self._pool.lend() as connection:
                session = _Session(connection)
                named = await self._settings_with_tenant(session)
                if not named:
                    yield session
                    return
                async with connection.transaction(isolation="read_committed"):
                    await _name_tenant(session, named)
                    yield session

    @override
    @asynccontextmanager
    async def _read_queue(self) -> AsyncIterator[Session]:
        with acting_for(ALL):
            async with self._read() as session:
                yield session

    @override
    @asynccontextmanager
    async def _write(self, *, urgent: bool = False) -> AsyncIterator[Session]:
        with _store_errors():
            async with (
                self._pool.lend(urgent=urgent) as connection,
                connection.transaction(isolation="read_committed"),
            ):
                session = _Session(connection)
                await _name_tenant(session, await self._settings_with_tenant(session))
                yield session

    async def _settings_with_tenant(self, session: Session) -> Mapping[str, str]:
        """Return what to set so that a guarded user sees the tenant that the call is about.

        It is empty for a user who sees the rows without it.
        """
        tenant = acting_tenant.get()
        if tenant is UNSAID:
            return {}
        if self._to_name is None:
            self._to_name = await settings_to_name(session)
        if not self._to_name:
            return {}
        if tenant is None or isinstance(tenant, All):
            raise ConfigurationError(
                "The database shows this user the work of one tenant at a time, so name the "
                "tenant. Workers, and work for all tenants or without one, need another user."
            )
        return dict.fromkeys(self._to_name, tenant_value(tenant))

    @override
    def _names(self, names: Sequence[str]) -> object:
        return list(names)

    @override
    def _write_once(self) -> AbstractAsyncContextManager[Session]:
        return self._read()  # PostgreSQL commits a statement outside a transaction by itself.

    @override
    def _join_driver(self, connection: object) -> Session:
        if not isinstance(connection, asyncpg.Connection | PoolConnectionProxy):
            raise ConfigurationError(
                "The PostgreSQL backend joins an asyncpg connection, or a SQLAlchemy "
                "AsyncSession or AsyncConnection that uses postgresql+asyncpg."
            )
        if not connection.is_in_transaction():
            raise ConfigurationError(
                "This connection has no open transaction. "
                "Use it inside 'async with connection.transaction()'."
            )
        return _Session(connection)

    @override
    @asynccontextmanager
    async def _undone_if_refused(self, session: Session) -> AsyncIterator[None]:
        """Use a savepoint: going back to it releases the row locks taken since."""
        await session.run("SAVEPOINT fairlane_action")
        try:
            yield
        except FairlaneError:
            await session.run("ROLLBACK TO SAVEPOINT fairlane_action")
            raise
        await session.run("RELEASE SAVEPOINT fairlane_action")

    @override
    async def _prepare_database(self) -> None:
        """Nothing precedes the first migration."""

    @override
    @asynccontextmanager
    async def _migrating(self) -> AsyncIterator[Session]:
        async with self._write() as session:
            await session.rows("SELECT pg_advisory_xact_lock(?)", _MIGRATION_LOCK)
            await session.run(
                "CREATE TABLE IF NOT EXISTS fairlane_schema (version INTEGER NOT NULL PRIMARY KEY)"
            )
            yield session

    @override
    async def _keep_guards(self, session: Session, guard: TenantGuard | None) -> None:
        await keep_guards(session, guard)
        self._to_name = None

    @override
    async def _has_schema(self, session: Session) -> bool:
        rows = await session.rows("SELECT to_regclass('fairlane_schema') IS NOT NULL AS found")
        return bool(rows[0]["found"])

    @override
    async def _remember_tenant(self, session: Session, tenant: str, lane: str) -> None:
        await session.run(
            "INSERT INTO fairlane_tenants (tenant, lane) VALUES (?, ?)"
            " ON CONFLICT (tenant, lane) DO NOTHING",
            tenant,
            lane,
        )

    @override
    async def _keep_first_key(self, session: Session, *values: object) -> bool:
        inserted = await session.run(
            "INSERT INTO fairlane_idempotency_keys"
            " (tenant, kind, idempotency_key, fingerprint, job_id, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (tenant, kind, idempotency_key) DO NOTHING",
            *values,
        )
        return inserted == 1

    @override
    async def _keep_first_key_at_once(self, session: Session, *values: object) -> bool:
        # An error ends the whole transaction in PostgreSQL, except inside a savepoint. Going back
        # to it also undoes the change of the setting.
        found = await session.rows("SELECT current_setting('lock_timeout') AS wait")
        await session.run("SAVEPOINT fairlane_key")
        try:
            await session.rows(_SET_LOCK_TIMEOUT, f"{int(KEY_WAIT_SECONDS * 1000)}ms")
            kept = await self._keep_first_key(session, *values)
            await session.rows(_SET_LOCK_TIMEOUT, found[0]["wait"])
        except StoreError as exc:
            await session.run("ROLLBACK TO SAVEPOINT fairlane_key")
            await session.run("RELEASE SAVEPOINT fairlane_key")
            if isinstance(exc.__cause__, asyncpg.LockNotAvailableError):
                raise IdempotencyKeyBusyError from exc
            raise
        await session.run("RELEASE SAVEPOINT fairlane_key")
        return kept

    @override
    async def _existing_key(self, session: Session, tenant: str, kind: str, key: str) -> list[Row]:
        return await session.rows(
            "SELECT fingerprint, job_id FROM fairlane_idempotency_keys"
            " WHERE tenant = ? AND kind = ? AND idempotency_key = ?",
            tenant,
            kind,
            key,
        )

    @override
    async def _lock_ordering_key(self, session: Session, tenant: str, key: str) -> None:
        # The tenant's length keeps ("a", "bc") and ("ab", "c") apart.
        name = f"fairlane:{len(tenant)}:{tenant}:{key}"
        await session.rows("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", name)

    @override
    async def _waiting_tenants(self, session: Session, work: WorkFilter) -> list[Row]:
        """Collect the tenants one by one while they are few, which a deep queue does not slow."""
        lanes = list(work.lanes)
        found = await session.rows(_FEW_TENANTS, lanes, TENANTS_PER_ROUND + 1)
        tenants = []
        for lane in work.lanes:
            passed = passed_over(work, lane)
            mine = [row for row in found if row["lane"] == lane]
            if len(mine) > TENANTS_PER_ROUND:
                mine = await self._longest_without_a_start(session, lane, passed)
            tenants += [row for row in mine if row["tenant"] not in passed]
        return tenants

    @override
    async def _start_waiting(
        self, session: Session, job_ids: Sequence[str], owner: str, lease_seconds: float
    ) -> list[Row]:
        time, value = self._time()
        chosen = self.claimable_jobs.format(time="(SELECT now FROM clock)")
        statement = _CLAIM.format(time=time, chosen=chosen)
        return await session.rows(statement, *value, padded(job_ids), owner, micros(lease_seconds))

    @override
    async def _mark_started(
        self, session: Session, chosen: Sequence[Row], owner: str, lease_seconds: float
    ) -> None:
        if not chosen:
            return
        ids = padded([row["id"] for row in chosen])
        now = chosen[0]["now"]
        await session.rows(_START_LOCKED, now, ids, owner, micros(lease_seconds))

    @override
    async def _succeed(
        self, session: Session, endings: Sequence[tuple[Job, Settlement]]
    ) -> Collection[str]:
        time, value = self._time()
        ids, owners, generations = zip(*[fence(job) for job, _ in endings], strict=True)
        progress = [None if s.progress is None else as_text(s.progress) for _, s in endings]
        rows = await session.rows(
            _SUCCEED.format(time=time),
            list(ids),
            list(owners),
            list(generations),
            [settlement.result for _, settlement in endings],
            progress,
            *value,
        )
        return [row["job_id"] for row in rows]

    @override
    async def _store_job(self, session: Session, job_id: str, job: JobSubmission) -> None:
        """Do everything in one statement, so that a submission takes one round trip."""
        if job.ordering_key is not None:  # Its lock has to come before the job gets its number.
            await super()._store_job(session, job_id, job)
            return
        insertion, values = self._insertion(job_id, job)
        statement = "".join(
            (
                "WITH tenant AS (INSERT INTO fairlane_tenants (tenant, lane) VALUES (?, ?)"
                " ON CONFLICT (tenant, lane) DO NOTHING), job AS (",
                insertion,
                " RETURNING id) SELECT pg_notify(?, '') FROM job",
            )
        )
        tenant = tenant_value(job.tenant)
        await session.rows(statement, tenant, job.lane, *values, CHANNEL)

    @override
    async def _announce(self, session: Session) -> None:
        await session.rows("SELECT pg_notify(?, '')", CHANNEL)


class _Session:
    def __init__(self, connection: Connection) -> None:
        self._connection = connection

    async def run(self, sql: str, *values: object) -> int:
        text, flat = _numbered(sql, values)
        with _store_errors():
            status = await self._connection.execute(text, *flat)
        count = status.rpartition(" ")[2]  # For example "UPDATE 1" or "INSERT 0 1".
        return int(count) if count.isdigit() else 0

    async def rows(self, sql: str, *values: object) -> list[Row]:
        text, flat = _numbered(sql, values)
        with _store_errors():
            return cast("list[Row]", await self._connection.fetch(text, *flat))

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        # The driver sends all rows at once and waits for one answer.
        text = _placeholders(sql)
        with _store_errors():
            await self._connection.executemany(text, rows)


async def _name_tenant(session: Session, settings: Mapping[str, str]) -> None:
    """Set the tenant until the transaction ends."""
    for setting, tenant in settings.items():
        await session.rows("SELECT set_config(?, ?, true)", setting, tenant)


def _numbered(sql: str, values: Sequence[object]) -> tuple[str, list[object]]:
    """Write a statement and its values as PostgreSQL expects them."""
    if not values:  # A name in it may hold a question mark.
        return sql, []
    text, flat = expand(sql, values)
    return _placeholders(text), flat


def _placeholders(sql: str) -> str:
    """Turn each ``?`` into the ``$1`` style that PostgreSQL expects."""
    first, *rest = sql.split("?")
    return first + "".join(f"${n}{part}" for n, part in enumerate(rest, start=1))


async def _limit_silence(connection: "asyncpg.Connection[Any]") -> None:
    # The driver has no public way to its transport.
    end_when_silent(getattr(connection, "_transport", None))


async def _until_ended(connection: "asyncpg.Connection[Any]", ended: asyncio.Event) -> None:
    """Wait until the connection ends, asking it now and then whether it still answers."""
    while not ended.is_set():
        try:
            async with asyncio.timeout(LISTENER_CHECK_SECONDS):
                await ended.wait()
        except TimeoutError:
            await connection.execute("SELECT 1", timeout=LISTENER_CHECK_SECONDS)


_MEANINGS: Final[tuple[tuple[tuple[type[Exception], ...], Callable[[], StoreError]], ...]] = (
    (
        (asyncpg.UniqueViolationError,),
        partial(DuplicateRowError, "PostgreSQL refused a duplicate row."),
    ),
    (
        (asyncpg.DeadlockDetectedError, asyncpg.SerializationError),
        partial(StoreConflictError, "PostgreSQL undid a transaction that met another one."),
    ),
    # The tables gained a column. The driver has forgotten its statements, so a repeat works.
    (
        (asyncpg.InvalidCachedStatementError,),
        partial(StoreConflictError, "PostgreSQL undid a transaction as the tables changed."),
    ),
    (
        (asyncpg.LockNotAvailableError, asyncpg.TooManyConnectionsError),
        partial(StoreBusyError, "PostgreSQL could not serve the request in time."),
    ),
    (
        (asyncpg.CannotConnectNowError,),
        partial(StoreBusyError, "PostgreSQL is starting or stopping. Try again in a moment."),
    ),
    (
        (TimeoutError,),
        partial(StoreBusyError, "No PostgreSQL connection was free or answered in time."),
    ),
    ((asyncpg.UndefinedTableError, asyncpg.UndefinedColumnError), MissingTablesError),
    ((asyncpg.ReadOnlySQLTransactionError,), partial(ReadOnlyServerError, "PostgreSQL")),
    (
        (asyncpg.InvalidAuthorizationSpecificationError,),
        partial(
            StoreError,
            "PostgreSQL refused the login. Check the user and the password in the URL, and that "
            "the server lets this user in from this host.",
        ),
    ),
    (
        (asyncpg.InvalidCatalogNameError,),
        partial(StoreError, "PostgreSQL has no database with the name in the URL."),
    ),
    (
        (asyncpg.InsufficientPrivilegeError,),
        partial(
            StoreError,
            "PostgreSQL refused the operation. Its user lacks a right for it, or is guarded and "
            "the transaction does not name the tenant of this work.",
        ),
    ),
)
"""What an error of the driver means. The first that fits counts."""


@contextmanager
def _store_errors() -> Iterator[None]:
    try:
        yield
    except _FAILURES as exc:
        raise _translated(exc) from exc


def _translated(error: Exception) -> StoreError:
    for kinds, meaning in _MEANINGS:
        if isinstance(error, kinds):
            return meaning()
    name = type(error).__name__
    if isinstance(error, OSError):
        return StoreError(
            f"PostgreSQL cannot be reached: {name}. Check that it runs, and the host and the port "
            "in the URL."
        )
    return StoreError(f"PostgreSQL could not complete the operation: {name}.")
