"""A database of its own on a MySQL server set aside for tests."""

from typing import Any, override
from urllib.parse import urlsplit, urlunsplit

import asyncmy
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from fairlane.infrastructure.persistence.mysql import connection_options
from support.databases import Database, Transaction


class MysqlDatabase(Database):
    def __init__(self, url: str, name: str) -> None:
        self._server_url = url
        self.name = name
        self.url = urlunsplit(urlsplit(url)._replace(path=f"/{name}"))

    @override
    async def create(self) -> None:
        await _query(self._server_url, f"CREATE DATABASE `{self.name}`")

    @override
    async def drop(self) -> None:
        await _query(self._server_url, f"DROP DATABASE `{self.name}`")

    @override
    async def begin(self) -> Transaction:
        connection = await asyncmy.connect(**connection_options(self.url))
        await connection.begin()
        return _MysqlTransaction(connection)

    @override
    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return await _query(self.url, sql)

    def sqlalchemy_engine(self) -> AsyncEngine:
        options = connection_options(self.url)
        return create_async_engine(
            "mysql+asyncmy://", async_creator=lambda: asyncmy.connect(**options)
        )


class _MysqlTransaction(Transaction):
    def __init__(self, connection: Any) -> None:
        self.connection = connection

    @override
    async def run(self, sql: str) -> None:
        async with self.connection.cursor() as cursor:
            await cursor.execute(sql)

    @override
    async def commit(self) -> None:
        await self.connection.commit()

    @override
    async def rollback(self) -> None:
        await self.connection.rollback()

    @override
    async def close(self) -> None:
        await self.connection.ensure_closed()


async def _query(url: str, sql: str) -> list[tuple[Any, ...]]:
    connection = await asyncmy.connect(autocommit=True, **connection_options(url))
    try:
        async with connection.cursor() as cursor:
            await cursor.execute(sql)
            return [tuple(row) for row in await cursor.fetchall()]
    finally:
        await connection.ensure_closed()
