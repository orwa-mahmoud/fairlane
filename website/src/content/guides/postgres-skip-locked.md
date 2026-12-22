---
order: 4
topic: production
label: "SKIP LOCKED queues"
title: "'Build a queue with FOR UPDATE SKIP LOCKED, or not'"
description: "SELECT FOR UPDATE SKIP LOCKED makes a small PostgreSQL job queue in Python. See the query, then what it still lacks before you can rely on it."
answer: "SKIP LOCKED lets several workers take different rows without waiting for each other. It is the right base for a job queue. Retries, crashes, wake-ups and fairness between tenants still have to be built on it."
---

## The famous query

```sql
UPDATE jobs SET state = 'running'
WHERE id = (
    SELECT id FROM jobs
    WHERE state = 'waiting'
    ORDER BY created_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING *;
```

Two workers that run it at the same moment get two different jobs. PostgreSQL has had `SKIP LOCKED` since version 9.5 and MySQL since version 8.0. SQL Server has the
`READPAST` hint. The manuals of [PostgreSQL](https://www.postgresql.org/docs/current/sql-select.html), [MySQL](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)
and [SQL Server](https://learn.microsoft.com/en-us/sql/t-sql/queries/hints-transact-sql-table) all name queues as the use for it.

## What it does not do

- **A worker dies.** The row says `running` for ever. You need leases, renewals and a way to refuse the result of a worker that was only paused.
- **A job fails.** You need attempts, delays that grow, and a place for errors.
- **One tenant adds ten thousand rows.** `ORDER BY created_at` makes everybody else wait for them.
- **Nothing to do.** Polling faster loads the database and polling slower delays jobs. You need `LISTEN` and `NOTIFY`, and a poll for the times when a notification is lost.
- **Two jobs must not overlap.** `SKIP LOCKED` knows nothing about jobs that belong together.
- **The email was sent, but the commit failed.** No query can solve that.

Each is manageable. Together they are a library, with tests that kill workers at bad moments.

## What Fairlane does with it

Fairlane claims jobs with `FOR UPDATE SKIP LOCKED` on PostgreSQL and MySQL and with `READPAST` on SQL Server, and adds the list above. A claim is a short transaction, so
no row is locked while a job runs.

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Resize:
    image: int


@jobs.job("resize", Resize)
async def resize(context: JobContext, payload: Resize) -> None: ...
```

## When your own query is enough

If a single worker runs jobs that are quick, safe to repeat and all from one tenant, write the query. It is ten lines, and you will understand all of them.

Otherwise [run your first job on PostgreSQL](/databases/postgresql/).
