---
order: 9
topic: capacity
label: Take jobs ahead
title: "Prefetch jobs in a Python worker, and what it costs"
description: "Let a busy worker take its next jobs before it has room for them. When this makes many short jobs faster, what it costs, and when to leave it off."
answer: "Set FAIRLANE_JOBS_AHEAD to the number of jobs a busy worker may take early. It helps with many very short jobs. It is off by default, because other workers cannot run those jobs meanwhile."
---

## What it does

A worker with no free place normally waits until a job ends, and then asks the database for the next one. With this setting it asks
earlier and keeps the next jobs at hand. Each starts the moment a place is free.

```python
from fairlane import Settings

settings = Settings(jobs_ahead=32)
```

The variable `FAIRLANE_JOBS_AHEAD` does the same.

## When to use it

Use it for many jobs of a few milliseconds each. Asking for a job then takes about as long as running it.

Leave it off for jobs of a second or more. The time to ask hardly matters there, and what it costs grows with the length of the jobs.

## What it gains

Measured on PostgreSQL on 23 December 2026, with 16 jobs at a time:

| | Default | 64 jobs ahead |
| --- | --- | --- |
| Jobs without work, a second | 1,809 | 2,119 |
| Jobs of 20 ms, a second | 530 | 582 |
| Wait of a second tenant behind 1,500 jobs | 63 ms | 209 ms |

The worker ran in a container with 4 CPUs and 2 GiB, and PostgreSQL 17 in one with 2 CPUs and 1 GiB. The second tenant's job arrived
behind 1,500 waiting jobs of 100 ms.

## What it costs

- **A job can wait next to a free worker.** Jobs that one worker has taken cannot run on another.
- **Urgent work starts later.** It waits for the jobs that were already taken, and so does a tenant that has just arrived.
- **A lost worker delays more jobs.** Those it had taken wait until their leases end, 30 seconds by default, and have used an attempt.
- **Jobs show as running** from the moment they are taken.

If jobs simply run in the order they were submitted, on one worker, and are short, there is little to lose.

## What stays the same

- No job runs more often than without the setting, and nothing is stored later.
- Jobs with the same [ordering key](/features/ordered-jobs/) still run one after another.
- [Limits for each tenant](/features/tenant-limits/) hold, and jobs taken early count. A tenant at its limit gains nothing.
- A worker that is [stopped](/features/graceful-shutdown/) gives the jobs back unused.
- A job on its last attempt is never taken early, so it cannot fail without having run.
