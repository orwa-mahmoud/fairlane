---
order: 2
topic: time
label: Delayed jobs
title: "Run a background job later in Python"
description: "Delay a job by minutes or months. The time is stored in your database, so a restart does not lose it. Until then you can cancel the job or run it now."
answer: "Pass due_at with a time zone to client.enqueue(). The job is stored now and starts when it is due, also if every process was restarted in between."
---

## In an hour, or on a date

```python
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Reminder:
    cart: int


@jobs.job("remind", Reminder)
async def remind(context: JobContext, reminder: Reminder) -> None: ...


job = await client.enqueue(
    remind,
    Reminder(cart=7),
    tenant="shop",
    due_at=datetime.now(UTC) + timedelta(hours=1),
    idempotency_key="remind-7",
)
```

A time without a zone is refused, because it means something else on every server.

`asyncio.sleep` and in-memory timers lose the job when the process ends. Here it is a row, so nothing has to stay running until then.

## Change your mind

If the customer pays in the meantime, cancel the job:

```python
await client.cancel(job.job_id, tenant="shop", actor="checkout", reason="paid")
```

It is just as good to check in the handler whether the reminder still makes sense. That also covers a payment one second before.

## Run it now after all

A job saved for tonight can run at once:

```sh
fairlane run-now JOB_ID --tenant shop --actor orla
```

It starts as soon as there is room and does not run again at the old time. The admin page has a button for it, and in Python it is
`client.run_now(job_id, tenant="shop", actor="orla")`. The handler still finds the time you asked for in `context.scheduled_for`. A job
that waits for its next attempt after a failure can be run now in the same way.

## How exact is it?

A job starts when it is due and a worker has room. In the [measurements](/docs/performance/) delayed jobs started 3 ms after their time on SQLite and
12 ms after it on PostgreSQL, at the median.

## Something that repeats

Do not let a job submit itself again. [Use a schedule](/features/schedules/), which cannot break the chain when one run fails.
