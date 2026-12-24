---
order: 3
topic: choosing
label: "Move from Celery"
title: "Move background jobs from Celery to your database"
description: "Translate Celery tasks, delay, countdown, retries, acks_late and beat schedules to Fairlane, and move a running application over one job at a time."
answer: "Register each task as a Fairlane job with a dataclass payload, send new work to Fairlane, and let the Celery workers finish what they already have. Both can run side by side."
---

## What corresponds to what

| In Celery | In Fairlane |
| --- | --- |
| `@app.task` | `@jobs.job("kind", Payload)` |
| `task.delay(7)` | `await client.enqueue(task, Payload(7), tenant="shop")` |
| `countdown=60`, `eta=...` | `due_at=` with a time zone |
| `autoretry_for`, `retry_backoff` | On by default, change it with `retry=RetryPolicy(...)` |
| `max_retries=4` | `max_attempts=5`, which counts the first run |
| `acks_late=True` | Always: a job is only done when its handler has ended |
| `time_limit` | `timeout_seconds=` |
| celery beat | `client.schedule(...)`, no extra process |
| `AsyncResult(id).get()` | `await client.wait(job_id, tenant="shop")` |

As in Celery, do not wait for a job inside a handler. The job that waits keeps its place, and when every place holds one that waits,
nothing runs. Let the handler submit what comes next as its last step.

## A task, before and after

A Celery task takes loose arguments. A Fairlane job takes one dataclass, so a wrong field fails when you submit and not
hours later in a worker.

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Invoice:
    number: int


@jobs.job("send-invoice", Invoice, max_attempts=5, timeout_seconds=30)
async def send_invoice(context: JobContext, invoice: Invoice) -> None: ...


await client.enqueue(send_invoice, Invoice(number=7), tenant="shop")
```

If the task computes for a long time, write a plain function and
[give it the compute profile](/guides/cpu-bound-jobs/).

## Move one job at a time

1. Create the tables with `fairlane migrate`, and start a Fairlane worker beside the Celery workers.
2. Change one task's callers to `client.enqueue`. Leave the Celery task in place.
3. Wait until its Celery queue is empty, then delete the task.
4. Repeat. Move the beat entries last, and remove each from beat in the same deployment that schedules it here.

Submit [inside your transaction](/features/transactional-enqueue/) while you are at it. Code that used an after-commit hook to
call `delay` no longer needs it.

## What you will miss

Fairlane has no chains, groups or chords. A handler can submit the next job itself.

To watch the queue, use the [admin page](/features/admin-page/), [the command line](/docs/operations/) and [metrics](/features/metrics/).
