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

## Change it without a deployment

```python
await client.change_schedule("daily", tenant="acme", rule="0 */8 * * *", zone="Europe/London")
await client.add_schedule(
    "daily at two", copy_of="daily", tenant="acme", rule="0 14 * * *", zone="Europe/London"
)
await client.run_schedule("daily", tenant="acme", actor="ada")
```

| Method | What it does |
| --- | --- |
| `change_schedule` | Other times, which stay in force when your application calls `schedule` again |
| `restore_schedule` | Back to the times that your application gave |
| `add_schedule` | More times for the same job. It gets the input of the first schedule, and also a new one |
| `run_schedule` | One run now. The schedule goes on as before |

An admin can do the same in the [browser](/features/admin-page/#change-when-a-job-runs), if you allow it. The commands are `fairlane schedules
change`, `restore`, `add` and `run`.

Deleting a schedule leaves the ones added to it in place.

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
