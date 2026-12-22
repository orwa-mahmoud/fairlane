---
order: 1
topic: time
label: Recurring jobs
title: Schedule recurring asyncio jobs with time zones
description: Cron rules stored in your database, with time zones, clock changes and missed runs handled. Call it on every start without creating duplicates.
answer: Call client.schedule() with a name, a five-field cron rule and a time zone. The schedule lives in your database, so any number of workers create each run once.
---

## Create a schedule

```python
await client.schedule(
    report,
    Report("daily"),
    name="daily",
    tenant="acme",
    rule="30 8 * * MON-FRI",
    zone="Europe/London",
)
```

The five fields are minute, hour, day of month, month and day of week. You can call this on every start of
your application: an unchanged rule keeps its next run.

## Check a rule before you use it

```sh
fairlane schedules preview "30 8 * * MON-FRI" Europe/London
```

The command prints the coming runs in UTC.

## When clocks change

A fixed time still runs once on the days when clocks change. If the clocks skip it, it runs at the change. If
it comes twice, it runs the first time. A rule with `*` as its hour follows elapsed time.

## After downtime

By default a schedule runs once for everything it missed.

| Option | After downtime |
| --- | --- |
| The default | One run for all that were missed |
| `missed=Missed.SKIP` | No run for the missed ones |
| `missed=Missed.ALL` | Each missed run, up to the 100 most recent |

## Time zone data

Zones other than `UTC` need time zone data. On Windows it is installed with Fairlane. Other systems have their own,
but small container images often leave it out. Install the `tzdata` package there, from PyPI or your system's.
