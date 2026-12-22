---
order: 2
topic: frameworks
label: "SQLAlchemy"
title: "Enqueue a job in a SQLAlchemy async transaction"
description: "Store a row and its background job in one SQLAlchemy AsyncSession transaction on PostgreSQL. Get the driver connection and pass it to the queue."
answer: "Flush the session, take the driver's connection from it with get_raw_connection(), and pass that to client.enqueue(). The job is written in the session's transaction and commits with it."
---

## The code

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Confirmation:
    order: int


@jobs.job("confirm-order", Confirmation)
async def confirm_order(context: JobContext, payload: Confirmation) -> None: ...


async with session.begin():
    session.add(Order(number=7))
    await session.flush()
    connection = await session.connection()
    raw = await connection.get_raw_connection()
    await client.enqueue(
        confirm_order,
        Confirmation(order=7),
        tenant="shop",
        connection=raw.driver_connection,
    )
```

`Order` is your mapped class, `session` an `AsyncSession` of an engine with `postgresql+asyncpg://`, and `client` a Fairlane client for the
same database.

- `flush()` sends the order, and with that SQLAlchemy opens the transaction in PostgreSQL.
- `driver_connection` is the asyncpg connection under SQLAlchemy's wrapper.
- Fairlane writes through it and leaves the commit to `session.begin()`.

If the block raises, both the order and the job are gone. When it commits, PostgreSQL notifies the workers, so the job starts at once.

## Why the flush is needed

SQLAlchemy begins the transaction on the database with the first statement it sends, not with `session.begin()`. Until then the connection
has no open transaction, and Fairlane refuses to write a job that would be committed on its own:

```text
This connection has no open transaction.
```

After the flush you can also use an id that the database gave to the order.

## In a helper

You will need these lines in more than one place, so give them a name:

```python
async def enqueue_with(session, job, payload, **options):
    await session.flush()
    raw = await (await session.connection()).get_raw_connection()
    return await client.enqueue(
        job, payload, connection=raw.driver_connection, **options
    )
```

If nothing has been added to the session yet, run any statement first.

## Two pools

The session's engine and the Fairlane client each have a pool. The job is written through the session's connection, so submitting takes none
from Fairlane's. [Count both](/guides/connection-pool-exhaustion/) against the limit of your database.
