"""A change to an application's own table, made the same way on every database."""

from collections.abc import Awaitable
from typing import Any

from support.databases import Database


async def create_effects(database: Database) -> None:
    transaction = await database.begin()
    await transaction.run("CREATE TABLE effects (job_id VARCHAR(64) NOT NULL)")
    await transaction.commit()
    await transaction.close()


async def effects(database: Database) -> list[str]:
    """Return the ids of the jobs that changed something, once for each change."""
    return [row[0] for row in await database.rows("SELECT job_id FROM effects ORDER BY job_id")]


def add_effect(connection: Any, job_id: str) -> Awaitable[None] | None:
    """Run as an operation. Two of the drivers have an async connection."""
    driver = type(connection).__module__.partition(".")[0]
    if driver == "asyncmy":
        return _with_cursor(connection, job_id)
    if driver == "asyncpg":
        return _with_awaitable(connection, job_id)
    connection.execute("INSERT INTO effects VALUES (?)", (job_id,))
    return None


async def _with_cursor(connection: Any, job_id: str) -> None:
    async with connection.cursor() as cursor:
        await cursor.execute("INSERT INTO effects VALUES (%s)", (job_id,))


async def _with_awaitable(connection: Any, job_id: str) -> None:
    await connection.execute("INSERT INTO effects VALUES ($1)", job_id)
