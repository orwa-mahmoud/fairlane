---
order: 2
topic: safety
label: Your own transaction
title: Enqueue a job in the same database transaction
description: Write a row and its background job in one transaction, so a rollback leaves neither and a commit leaves both. With code for four databases.
answer: Pass your open connection to client.enqueue(). Fairlane writes the job through it and never commits, so the job exists exactly when your own change does.
elsewhere: "Procrastinate and PgQueuer do this on PostgreSQL, and DBOS describes it for a database that also holds its own tables. Fairlane does it on PostgreSQL, MySQL, SQL Server and SQLite."
---

## The problem

An order is stored and its confirmation is queued. If the job goes to a separate broker, two things can
go wrong. The broker accepts the job and the database rolls back, so a worker confirms an order that does
not exist. Or the database commits and the program dies before it reaches the broker, so nobody is ever
told.

When the queue is a table in the same database, one transaction covers both.

## Write both, or neither

```python
async with connection.transaction():
    await connection.execute("INSERT INTO orders ...")
    await client.enqueue(
        confirm_order,
        Order(number=7),
        tenant="shop",
        idempotency_key="order-7",
        connection=connection,
    )
client.wake()
```

- `connection=connection` makes Fairlane write through your connection. It never commits or rolls back.
  A [SQLAlchemy session](/guides/sqlalchemy-transaction/) works too.
- `idempotency_key` makes the request repeatable. If your code retries the whole transaction, the same key
  returns the job that already exists.
- `client.wake()` after the commit starts the job at once. PostgreSQL needs no call, because it notifies the
  workers when you commit. Without a call on the other databases, the next poll finds the job.

## Open the transaction your database needs

| Database | Before you enqueue |
| --- | --- |
| PostgreSQL | Be inside `async with connection.transaction()` |
| MySQL | Call `await connection.begin()` |
| SQL Server | Keep `autocommit` off |
| SQLite | Nothing in Python's default mode. Run `BEGIN` first with `isolation_level=None` |

On SQLite, [submit the job before your own writes](/databases/sqlite/#enqueue-in-your-transaction).

## Cancel in the same transaction

An order and its waiting job can also go together:

```python
async with connection.transaction():
    await connection.execute("DELETE FROM orders ...")
    await client.cancel(job_id, tenant="shop", actor="orla", connection=connection)
client.wake()
```

`run_now`, `retry`, `resolve` and `run_schedule` take your connection too. A running job is refused here, because
[your open transaction would hold up its worker](/docs/jobs/#change-a-job-in-your-own-transaction).

## Keep the transaction short

A submission with an ordering key holds a lock until you commit, and other submissions with that key wait
for it. If the database ends your transaction because of a deadlock, you get `StoreConflictError`. Repeat
your own work then. Fairlane never repeats it for you.

## Try it

The [complete program](/docs/examples/#transaction) places one order that is rolled back and one that is
committed. It prints that the first job does not exist and that the second one ran.
