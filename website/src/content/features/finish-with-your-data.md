---
order: 9
topic: safety
label: Changes made once
title: "Change your data exactly once from a background job"
description: "Store a job's change and the end of the job in one database transaction. If the worker dies, both are stored or neither is, so a retry never repeats it."
answer: "Call context.finish() with a function that changes your data. Fairlane runs it and marks the job as done in the same transaction, so the change can never be made twice."
---

## The gap between acting and recording

A job adds 10 to a balance and its worker dies. Was the job marked as done? If the change and the mark are stored one after the other,
the worker can die between them. The job then runs again and adds another 10.

Fairlane keeps its jobs in your own database, so both fit in one transaction.

## Finish with the change

```python
import sqlite3
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Deposit:
    account: str
    amount: int


@jobs.writes("add-to-balance")
def add_to_balance(connection: sqlite3.Connection, account: str, amount: int) -> None:
    connection.execute("UPDATE accounts SET balance = balance + ? WHERE id = ?", (amount, account))


@jobs.job("deposit", Deposit)
async def deposit(context: JobContext, payload: Deposit) -> None:
    await context.finish(add_to_balance, payload.account, payload.amount)
```

`jobs.writes` registers a function that changes data. It gets a connection with an open transaction. On PostgreSQL and MySQL it is an
`async` function.

## What you can rely on

| What happens | Your change | The job |
| --- | --- | --- |
| Everything works | stored | succeeded |
| The function raises an error | not stored | retried as usual |
| The worker dies before the transaction ends | not stored | runs again |
| The worker dies right after it | stored | succeeded |
| Another worker has taken the job over | not stored | belongs to the other worker |

What the function returns becomes the result of the job.

## Rules

- **Call it last.** The job has ended when it returns. What the handler does afterwards cannot make it fail.
- **Do slow work first.** Call other services before `finish`, so that no transaction waits for them.
- **Your data has to be in the same database** as the jobs. For an email or a payment, use an
  [idempotency key or a step that must not repeat](/guides/avoid-duplicate-side-effects/).

It works in a job that runs in a [child process](/guides/cpu-bound-jobs/) too.
