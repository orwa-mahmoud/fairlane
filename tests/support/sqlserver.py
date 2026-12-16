"""A database of its own on a SQL Server set aside for tests."""

from typing import Any, override
from urllib.parse import urlsplit, urlunsplit

import mssql_python

from fairlane.infrastructure.persistence.sqlserver import connection_string
from support.databases import Database, Transaction


class SqlServerDatabase(Database):
    def __init__(self, url: str, name: str) -> None:
        self._server_url = url
        self.name = name
        self.url = urlunsplit(urlsplit(url)._replace(path=f"/{name}"))

    @override
    async def create(self) -> None:
        _query(self._server_url, f"CREATE DATABASE [{self.name}]")

    @override
    async def drop(self) -> None:
        _query(
            self._server_url,
            f"ALTER DATABASE [{self.name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE",
        )
        _query(self._server_url, f"DROP DATABASE [{self.name}]")

    @override
    async def begin(self) -> Transaction:
        return _SqlServerTransaction(mssql_python.connect(connection_string(self.url)))

    @override
    async def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return _query(self.url, sql)


class _SqlServerTransaction(Transaction):
    def __init__(self, connection: Any) -> None:
        self.connection = connection

    @override
    async def run(self, sql: str) -> None:
        with self.connection.cursor() as cursor:
            cursor.execute(sql)

    @override
    async def commit(self) -> None:
        self.connection.commit()

    @override
    async def rollback(self) -> None:
        self.connection.rollback()

    @override
    async def close(self) -> None:
        self.connection.close()


def _query(url: str, sql: str) -> list[tuple[Any, ...]]:
    connection = mssql_python.connect(connection_string(url), autocommit=True)
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return [tuple(row) for row in cursor.fetchall()] if cursor.description else []
    finally:
        connection.close()
