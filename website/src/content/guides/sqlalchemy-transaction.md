---
order: 2
topic: frameworks
label: "SQLAlchemy"
title: "Enqueue a job in a SQLAlchemy async transaction"
description: "Store a row and its background job in one SQLAlchemy AsyncSession transaction on PostgreSQL or MySQL. Pass the session to the queue."
answer: "Pass the AsyncSession to client.enqueue() as connection. The job is written in the session's transaction and commits with it."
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
    await client.enqueue(
        confirm_order,
        Confirmation(order=7),
        tenant="shop",
        connection=session,
    )
client.wake()
```

`Order` is your mapped class, `session` an `AsyncSession`, and `client` a Fairlane client for the same database. An `AsyncConnection` works
the same way.

If the block raises, both the order and the job are gone. `client.wake()` after the commit starts the job at once. PostgreSQL needs no
call, because it notifies the workers when you commit.

## The engine it needs

| Database | URL of the engine |
| --- | --- |
| PostgreSQL | `postgresql+asyncpg://` |
| MySQL | `mysql+asyncmy://` |

The Fairlane client takes the same address without the driver: `postgresql://` or `mysql://`.

Fairlane writes through the session's own connection, so both have to use the same driver. A session with another driver is refused, and
the message names the one it needs. For SQLite and SQL Server, SQLAlchemy's async engines use other drivers than Fairlane, so
[pass a connection of the driver](/features/transactional-enqueue/) there.

An engine with the isolation level `AUTOCOMMIT` has no transaction to join and is refused too.

## Use an id that the database gives

Fairlane does not flush the session. When the job needs the id of a new row, flush first:

```python
order = Order()
session.add(order)
await session.flush()
await client.enqueue(
    confirm_order,
    Confirmation(order=order.id),
    tenant="shop",
    connection=session,
)
```

## Two pools

The session's engine and the Fairlane client each have a pool. The job is written through the session's connection, so submitting takes none
from Fairlane's. [Count both](/guides/connection-pool-exhaustion/) against the limit of your database.
