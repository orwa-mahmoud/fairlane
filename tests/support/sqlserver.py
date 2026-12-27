"""A database of its own on a SQL Server set aside for tests."""

from typing import Any, override
from urllib.parse import urlsplit, urlunsplit

import mssql_python

from fairlane.infrastructure.persistence.sqlserver import connection_string
from support.databases import Database, Transaction

SESSION_IS_GONE = 6106


class SqlServerDatabase(Database):
    def __init__(self, url: str, name: str) -> None:
        self._server_url = url
        self.name = name
        self.url = urlunsplit(urlsplit(url)._replace(path=f"/{name}"))

    @override
    async def create(self) -> None:
        _query(self._server_url, f"CREATE DATABASE [{self.name}]")
        await self.keep_row_versions(True)

    async def keep_row_versions(self, wanted: bool) -> None:
        """Choose whether readers see the last committed row instead of waiting for a writer."""
        setting = "ON" if wanted else "OFF"
        _query(
            self._server_url,
            f"ALTER DATABASE [{self.name}] SET READ_COMMITTED_SNAPSHOT {setting}"
            " WITH ROLLBACK IMMEDIATE",
        )

    async def end_connections(self) -> None:
        _query(
            self._server_url,
            f"ALTER DATABASE [{self.name}] SET RESTRICTED_USER WITH ROLLBACK IMMEDIATE",
        )

    @override
    async def drop(self) -> None:
        # The driver keeps closed connections open. Taking the database from them waits for seconds.
        every = (
            "SELECT session_id, DB_NAME(database_id) FROM sys.dm_exec_sessions"
            " WHERE is_user_process = 1"
        )
        for session, name in _query(self._server_url, every):
            if name == self.name:
                _query(self._server_url, _end_session(session))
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


def _end_session(session: int) -> str:
    """Write the SQL that ends a session, or finds that it has ended by itself."""
    return (
        f"BEGIN TRY KILL {session} END TRY"
        f" BEGIN CATCH IF ERROR_NUMBER() <> {SESSION_IS_GONE} THROW END CATCH"
    )


def _query(url: str, sql: str) -> list[tuple[Any, ...]]:
    connection = mssql_python.connect(connection_string(url), autocommit=True)
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            return [tuple(row) for row in cursor.fetchall()] if cursor.description else []
    finally:
        connection.close()
