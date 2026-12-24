"""Sessions, transactions and row helpers that every part of the SQL store uses.

Statements use ``?`` for values. A tuple value fills an ``IN (?)`` list.
"""

from abc import ABC, abstractmethod
from asyncio import sleep
from collections.abc import Awaitable, Callable, Coroutine, Iterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta
from enum import Enum
from functools import wraps
from inspect import signature
from typing import Any, ClassVar, Final, Protocol

from fairlane import _jitter
from fairlane.domain.jobs.entities import All, validate_tenant
from fairlane.domain.jobs.ports import Clock
from fairlane.domain.scheduling.resources import Resources
from fairlane.errors import SchemaError, StoreConflictError, StoreError
from fairlane.infrastructure.persistence.schema import from_micros, to_micros

type Row = Mapping[str, Any]

NO_TENANT: Final = ""
"""What the tenant column holds when there is none. No tenant can have this name."""
TRANSACTION_TRIES: Final = 4
"""How often a transaction that the database undid is run."""

KEY_WAIT_SECONDS: Final = 0.05
"""How long a submission that must not wait for its key still waits for a lock.

It is for databases that cannot tell a key that is being saved from a lock held for a moment.
"""


class MissingTablesError(SchemaError):
    """A statement named a table or a column that the database does not have."""

    def __init__(self) -> None:
        StoreError.__init__(
            self,
            "The database does not have the tables that this release needs. "
            "Run 'fairlane migrate' first.",
        )


class Unsaid(Enum):
    """The type of ``UNSAID``."""

    UNSAID = "unsaid"


UNSAID: Final = Unsaid.UNSAID
"""Work that reads nothing of a tenant, or that does not say whose work it reads."""
acting_tenant: Final[ContextVar[str | All | Unsaid | None]] = ContextVar(
    "fairlane_acting_tenant", default=UNSAID
)
"""Whose work the present call is about, for a database that guards the rows of each tenant."""


@contextmanager
def acting_for(tenant: str | All | None) -> Iterator[None]:
    """Say whose work the block is about. Its own transactions then name that tenant."""
    token = acting_tenant.set(tenant)
    try:
        yield
    finally:
        acting_tenant.reset(token)


def for_tenant[**P, T](
    method: Callable[P, Coroutine[Any, Any, T]],
) -> Callable[P, Coroutine[Any, Any, T]]:
    """Let a method act for the tenant in its argument ``tenant``."""
    parameters = signature(method)

    @wraps(method)
    async def acting(*args: P.args, **kwargs: P.kwargs) -> T:
        with acting_for(parameters.bind(*args, **kwargs).arguments["tenant"]):
            return await method(*args, **kwargs)

    return acting


class ReadOnlyServerError(StoreError):
    """The server takes no writes, for example since another one took over from it.

    A pool closes the connection, because the address may lead to the new server by now.
    """

    def __init__(self, database: str) -> None:
        super().__init__(
            f"This {database} server takes no writes. If another one took over from it, the next "
            "connection may reach that one. Otherwise use the address of the server for writes."
        )


class Session(Protocol):
    """One connection, used for the length of one transaction."""

    async def run(self, sql: str, *values: object) -> int:
        """Execute a statement and return how many rows it changed."""
        ...

    async def rows(self, sql: str, *values: object) -> list[Row]: ...

    async def run_each(self, sql: str, rows: Sequence[Sequence[object]]) -> None:
        """Execute a statement once for each row of values, in their order. There may be none."""
        ...


type Then[T] = Callable[[Session, T], Awaitable[None]]
"""What follows an application's operation in the same transaction, given its result."""


class SqlBase(ABC):
    """Transactions over any database that provides sessions."""

    clock: ClassVar[str]
    """The database host's time in microseconds since 1970, as a part of a statement."""
    given_time: ClassVar[str] = "CAST(? AS BIGINT)"
    """The same for a time that is passed as a value."""

    def __init__(self, clock: Clock | None = None) -> None:
        self._clock = clock

    @abstractmethod
    def _read(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection for reading."""

    def _read_queue(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection for choosing work, which never waits for another transaction.

        A job that is locked at that moment may be left out. The next round finds it.
        """
        return self._read()

    @abstractmethod
    def _write(self, *, urgent: bool = False) -> AbstractAsyncContextManager[Session]:
        """Lend a connection inside a transaction that commits on success.

        Urgent transactions use a connection that ordinary work cannot take.
        """

    def _write_at_once(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection for a submission that must not wait for its idempotency key."""
        return self._write()

    def _write_once(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection for a single statement, which commits by itself or with this block."""
        return self._write()

    def _time(self) -> tuple[str, tuple[int, ...]]:
        """Return the present time as a part of a statement, and the values it needs.

        A statement that reads the clock itself saves a round trip.
        """
        if self._clock is not None:
            return self.given_time, (to_micros(self._clock()),)
        return self.clock, ()

    async def _now(self, session: Session) -> int:
        """Read the clock on its own, for example after waiting for a lock."""
        if self._clock is not None:
            return to_micros(self._clock())
        rows = await session.rows("".join(("SELECT ", self.clock, " AS now")))
        now: int = rows[0]["now"]
        return now

    async def _transact[T](
        self, work: Callable[[Session], Awaitable[T]], *, urgent: bool = False
    ) -> T:
        """Run work in its own transaction, repeating it when the database undid it whole.

        Only transactions the store owns are repeated. A lost connection is never retried here,
        because its commit may have succeeded.
        """
        return await repeated(lambda: self._write(urgent=urgent), work)

    async def _look[T](self, work: Callable[[Session], Awaitable[T]]) -> T:
        """Read, and read again when the database undid the read in favour of a writer."""
        return await repeated(self._read, work)


def expand(sql: str, values: Sequence[object]) -> tuple[str, list[object]]:
    """Give each tuple value as many placeholders as it has members, for ``IN (?)``."""
    parts = sql.split("?")
    flat: list[object] = []
    text = parts[0]
    for value, following in zip(values, parts[1:], strict=True):
        members = value if isinstance(value, tuple) else (value,)
        flat += members
        text += ", ".join(["?"] * len(members)) + following
    return text, flat


def tenant_value(tenant: str | None) -> str:
    """Return what the tenant column holds, refusing a name that no tenant can have."""
    validate_tenant(tenant)
    return NO_TENANT if tenant is None else tenant


def only(*, tenant: str | All | None, **others: str | None) -> tuple[str, list[object]]:
    """Return further conditions that keep only the wanted rows, and their values.

    A tenant of None means rows without a tenant. Any other None sets no condition.
    """
    wanted = {name: value for name, value in others.items() if value is not None}
    if not isinstance(tenant, All):
        wanted["tenant"] = tenant_value(tenant)
    return "".join(f" AND {name} = ?" for name in wanted), list(wanted.values())


def tenant_name(value: str) -> str | None:
    """Read the tenant column."""
    return None if value == NO_TENANT else value


def micros(seconds: float) -> int:
    return timedelta(seconds=seconds) // timedelta(microseconds=1)


def instant(value: int | None) -> datetime | None:
    return None if value is None else from_micros(value)


def demand(row: Row) -> Resources:
    return Resources(
        cpu_millicores=row["cpu_millicores"],
        memory_mib=row["memory_mib"],
        processes=row["processes"],
    )


def padded(job_ids: Sequence[str]) -> tuple[str, ...]:
    """Fill an ``IN (?)`` list up to a power of two, so that groups share a few statements.

    A database plans every statement text anew. A repeated id changes nothing.
    """
    size = 1 << (len(job_ids) - 1).bit_length()
    return (*job_ids, *[job_ids[-1]] * (size - len(job_ids)))


async def repeated[T](
    lend: Callable[[], AbstractAsyncContextManager[Session]],
    work: Callable[[Session], Awaitable[T]],
) -> T:
    for _ in range(TRANSACTION_TRIES - 1):
        try:
            async with lend() as session:
                return await work(session)
        except StoreConflictError:
            await sleep(_jitter.between(0.005, 0.05))
    async with lend() as session:
        return await work(session)
