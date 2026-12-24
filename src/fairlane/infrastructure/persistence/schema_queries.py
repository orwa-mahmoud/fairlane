"""Creates and changes the tables, and checks that this release can work with them."""

from abc import abstractmethod
from contextlib import AbstractAsyncContextManager
from typing import ClassVar

from fairlane.domain.tenant_guard import TenantGuard
from fairlane.errors import ConfigurationError, SchemaError
from fairlane.infrastructure.persistence.schema import (
    SCHEMA_VERSION,
    WORKS_WITH,
    TypeNames,
    statements,
)
from fairlane.infrastructure.persistence.sql_base import Session, SqlBase


class SchemaQueries(SqlBase):
    """Brings the tables from any earlier version to that of this release."""

    types: ClassVar[TypeNames]
    can_guard: ClassVar[bool] = False
    """Whether the database can show a user the rows of one tenant only."""

    async def migrate(self, guard: TenantGuard | None = None) -> None:
        if guard is not None and not self.can_guard:
            raise ConfigurationError(
                "Only PostgreSQL can guard the rows of each tenant. Run migrate without the guard."
            )
        await self._prepare_database()
        async with self._migrating() as session:
            current = await self._schema_version(session)
            if current > SCHEMA_VERSION:
                await self._require_support(session, current)
            for version in range(current + 1, SCHEMA_VERSION + 1):
                for statement in statements(version, self.types):
                    await self._change_schema(session, statement)
                await self._record_version(session, version)
            await self._keep_guards(session, guard)

    async def check_schema(self) -> None:
        async with self._read() as session:
            exists = await self._has_schema(session)
            current = await self._schema_version(session) if exists else 0
            if current < SCHEMA_VERSION:
                raise SchemaError(current, SCHEMA_VERSION)
            if current > SCHEMA_VERSION:
                await self._require_support(session, current)

    async def _keep_guards(self, session: Session, guard: TenantGuard | None) -> None:
        """Complete the row rules of every guarded user, if the database has such rules."""

    @abstractmethod
    async def _prepare_database(self) -> None:
        """Change settings that must precede the first migration."""

    @abstractmethod
    def _migrating(self) -> AbstractAsyncContextManager[Session]:
        """Lend a connection while no other process can migrate the same tables.

        The version table exists. Where the database allows it, everything is one transaction.
        """

    @abstractmethod
    async def _has_schema(self, session: Session) -> bool:
        """Tell whether the version table exists."""

    async def _schema_version(self, session: Session) -> int:
        rows = await session.rows("SELECT MAX(version) AS version FROM fairlane_schema")
        return rows[0]["version"] or 0

    async def _require_support(self, session: Session, current: int) -> None:
        """Raise ``SchemaError`` unless every later change to the tables allows this release."""
        rows = await session.rows(
            "SELECT MAX(COALESCE(works_with, version)) AS oldest FROM fairlane_schema"
            " WHERE version > ?",
            SCHEMA_VERSION,
        )
        oldest: int = rows[0]["oldest"]
        if oldest > SCHEMA_VERSION:
            raise SchemaError(current, SCHEMA_VERSION, oldest=oldest)

    async def _record_version(self, session: Session, version: int) -> None:
        if version < min(WORKS_WITH):  # The table has no place for it yet.
            await session.run("INSERT INTO fairlane_schema (version) VALUES (?)", version)
            return
        await session.run(
            "INSERT INTO fairlane_schema (version, works_with) VALUES (?, ?)",
            version,
            WORKS_WITH[version],
        )

    async def _change_schema(self, session: Session, statement: str) -> None:
        await session.run(statement)
