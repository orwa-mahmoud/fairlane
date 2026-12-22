---
order: 3
topic: scheduling
label: "Cron on several servers"
title: "Run a cron job once across several servers"
description: "A scheduler in every web process runs the job once per process. Keep the schedule in the database, where each run is created once for all workers."
answer: "Store the schedule with client.schedule(). Every worker looks at the same row, and the database lets only one of them create each run, so there is no leader to elect."
---

## Why it runs three times

A scheduler that lives in your application starts with every process. Three servers, or one server with three processes, send the daily report three
times. APScheduler's documentation says that
[sharing a job store among processes](https://apscheduler.readthedocs.io/en/3.x/faq.html#how-do-i-share-a-single-job-store-among-one-or-more-worker-processes)
leads to incorrect behaviour, and Celery's that [only a single scheduler](https://docs.celeryq.dev/en/stable/userguide/periodic-tasks.html) may run for a
schedule.

A single scheduler process solves that and becomes the one thing that must not fail.

## Let the database decide

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Report:
    name: str


@jobs.job("daily-report", Report)
async def daily_report(context: JobContext, report: Report) -> None: ...


await client.schedule(
    daily_report,
    Report("sales"),
    name="daily-sales",
    tenant="acme",
    rule="0 7 * * *",
    zone="Europe/Berlin",
)
```

Call this on every start of every process. The name identifies the schedule, and an unchanged rule keeps its next run.

When a run is due, whichever worker looks first creates the job. The others find that it exists. Any worker can stop at any time without a run being lost
or doubled.

## Look at your schedules

```sh
fairlane schedules list --tenant acme
```

## What "once" means

Each run creates one job. Like any job, that one [can be run again](/features/crash-recovery/) after a crash. If the report must not be sent
twice, [protect the sending](/guides/avoid-duplicate-side-effects/).
