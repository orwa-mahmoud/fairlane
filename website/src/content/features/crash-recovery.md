---
order: 6
topic: safety
label: Crash recovery
title: "What happens to a job when its worker crashes"
description: "A lease decides when a job of a dead worker may run again. How long that takes, what a paused worker can still do and which settings to change."
answer: "A running job is leased to its worker for 30 seconds and renewed every 10. If the worker dies, the lease ends and another worker takes the job over, so nothing is lost."
---

## How a dead worker is noticed

Nobody can tell a dead worker from a silent one. Fairlane therefore gives each running job a lease. The worker renews it while the job
runs, however long that takes. When renewals stop, the lease ends and the job is free again.

You do not have to guess how long your slowest job runs. The lease is about the worker and not about the job.

## What the next worker does

It runs the job again as a new attempt. Steps that were recorded are not repeated, because their results are stored:

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Import:
    file: str


@jobs.job("import", Import)
async def run_import(context: JobContext, payload: Import) -> int:
    rows = await context.step("read", lambda: load_rows(payload.file))
    return await context.step("store", lambda: store_rows(rows))
```

`load_rows` and `store_rows` are async functions of your own. If the worker died inside a step with `repeatable=False`, the job is not run again. It becomes `uncertain`, and
[a person decides](/guides/avoid-duplicate-side-effects/).

If that was the last attempt, the job fails for good. In both cases the worker that finds the job logs an error with its id, kind and
number of attempts, and [the metrics](/features/metrics/) count it in `fairlane_lost_jobs_total`.

## When no worker is left

Nothing can take the job over, so it waits. The admin page and `fairlane list` show it as **worker lost**, and in Python
`job.worker_lost_at` says when the lease ended. Start a worker and it takes the job over within seconds. You can also
[cancel the job](/features/timeouts-and-cancellation/#cancel-a-job), which ends it at once.

## A worker that was only paused

A virtual machine can freeze for a minute and wake up believing that it still owns the job. In Fairlane its result is refused,
because another worker has the job by then. What it does in other systems cannot be stopped, so send them
[a key that stays the same](/guides/avoid-duplicate-side-effects/#when-the-service-accepts-a-key).

## Recover sooner

`FAIRLANE_LEASE_SECONDS=15` halves the wait. A shorter lease makes a short interruption of the database more likely to cost a running
job its lease.

A worker that stops in an orderly way does not wait for any lease. [It hands its jobs back](/features/graceful-shutdown/).
