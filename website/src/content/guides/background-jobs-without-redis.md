---
order: 1
topic: choosing
label: "Jobs without Redis"
title: "Python background jobs without Redis or a broker"
description: "Run background jobs in Python with only the SQL database you already have. What you gain, what it costs, and when a separate broker is the better choice."
answer: "Keep the jobs in a table of your application's database and let workers claim them from there. You run one service less, and a job can be part of the same transaction as your data."
---

## What a broker adds

Most Python job queues hand jobs to Redis or RabbitMQ. That is one more service to run, secure, back up and monitor.
It is also a second place that holds state. Your data can be committed while the job is lost, or the other way round.

## What the database gives you

- **One transaction.** The order and its job are stored together, or neither is.
- **One backup.** Jobs, results and history are rows beside your data.
- **One place to look.** You can see every job with SQL or with one command.

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Receipt:
    order: int


@jobs.job("send-receipt", Receipt)
async def send_receipt(context: JobContext, receipt: Receipt) -> None: ...


await client.enqueue(send_receipt, Receipt(order=7), tenant="shop")
```

A worker is one command: `fairlane worker app:jobs`.

## What it costs

Every start and end of a job is a durable write, so the database limits how many jobs run in a second. The
[measurements](/docs/performance/) show what to expect on each database.

Without a notification, an idle worker finds new work at its next poll, one second apart by default. PostgreSQL notifies
workers when you commit, so nothing waits there. On the other databases [optional Redis wake-ups](/docs/databases/#redis)
remove the wait, and the queue goes on working when Redis is down.

## When a broker is the better choice

Use one if you need more jobs a second than your database can store durably, or if programs in other languages consume the
same queue. Fairlane is for Python applications that already have a database.

## Next

[Run your first job](/docs/quickstart/), or [compare Python job queues](/guides/choose-a-job-queue/).
