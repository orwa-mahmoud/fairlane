"""A schema of its own in a PostgreSQL database set aside for tests."""

from typing import Any, override
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import asyncpg
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from support.databases import Database, Transaction


class PostgresDatabase(Database):
    def __init__(self, url: str, schema: str) -> None:
        self._server_url = url
        self.schema = schema
        separator = "&" if "?" in url else "?"
        # The name tells this test's connections from others on the same server.
        self.url = f"{url}{separator}search_path={schema}&application_name={schema}"

    @override
    async def create(self) -> None:
        await self._administer(f'CREATE SCHEMA "{self.schema}"')

    @override
    async def drop(self) -> None:
        await self._administer(f'DROP SCHEMA "{self.schema}" CASCADE')

    @override
    async def begin(self) -> Transaction:
        connection = await asyncpg.connect(self.url)
        transaction = connection.transaction()
        await transaction.start()
        return _PostgresTransaction(connection, transaction)

    @override
    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        connection = await asyncpg.connect(self.url)
        try:
            return [tuple(row) for row in await connection.fetch(sql)]
        finally:
            await connection.close()

    def sqlalchemy_engine(self) -> AsyncEngine:
        return create_async_engine(
            "postgresql+asyncpg://", async_creator=lambda: asyncpg.connect(self.url)
        )

    async def create_user(self, name: str) -> str:
        """Create a user with an application's rights on the tables, and return its URL."""
        password = uuid4().hex
        await self._administer(
            f"CREATE ROLE {name} LOGIN PASSWORD '{password}';"
            f'GRANT USAGE ON SCHEMA "{self.schema}" TO {name};'
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES"
            f' IN SCHEMA "{self.schema}" TO {name}'
        )
        parts = urlsplit(self.url)
        server = parts.netloc.rpartition("@")[2]
        return urlunsplit(parts._replace(netloc=f"{name}:{password}@{server}"))

    async def drop_user(self, name: str) -> None:
        await self._administer(f"DROP OWNED BY {name}; DROP ROLE {name}")

    async def _administer(self, sql: str) -> None:
        connection = await asyncpg.connect(self._server_url)
        try:
            await connection.execute(sql)
        finally:
            await connection.close()


class _PostgresTransaction(Transaction):
    def __init__(self, connection: Any, transaction: Any) -> None:
        self.connection = connection
        self._transaction = transaction

    @override
    async def run(self, sql: str) -> None:
        await self.connection.execute(sql)

    @override
    async def commit(self) -> None:
        await self._transaction.commit()

    @override
    async def rollback(self) -> None:
        await self._transaction.rollback()

    @override
    async def close(self) -> None:
        await self.connection.close()
