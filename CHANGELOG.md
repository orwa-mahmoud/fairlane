# Changelog

## 0.1.3 (2026-12-24)

- A job whose worker died is shown as "Worker lost" until another worker takes it over, on the admin
  page and in `fairlane list` and `fairlane explain`. Your own screens find it in
  `job.worker_lost_at`, and `client.changes()` tells of it.
- Cancelling such a job ends it at once.

## 0.1.2 (2026-12-24)

- The admin page no longer says that a job is waiting after the job has ended.

## 0.1.1 (2026-12-24)

The same library as 0.1.0. `fairlane` and `fairlane-ui` are published together from the repository.

## 0.1.0 (2026-12-23)

Background jobs for asyncio in the database your application already uses.

- Submit jobs inside your own transaction, with repeatable requests and ordered work per key.
- Lanes with guaranteed CPU, memory and slots. Tenants take turns, and large jobs always get room.
- Retries, time limits, cancellation, recovery from lost workers, and steps that must not repeat.
- `context.finish()` changes your own data and ends the job in one transaction, so the change is made
  once even if the worker dies.
- `FAIRLANE_JOBS_AHEAD` lets a busy worker take its next jobs early, for many short jobs. Off by
  default.
- CPU work in child processes, recurring jobs with time zones, and cleanup by age.
- The `fairlane` command to run workers and to find, explain and repair jobs.
- An admin page to see and repair jobs, with search, dates, sorting and pages: on its own with a
  password, inside your app with your own login and rules, or as a web component in React, Angular
  and Vue. Its API is open to your own frontend.
- Schedules that an admin can change, repeat at more times or run once, from the page, the command
  line or `Client`. `disabled` and `FAIRLANE_UI_DISABLED` switch any action of the page off.
- Live updates of the page, and `client.changes()` to send them over a live connection of your own.
- Progress of a running job, as a percent and a text.
- A tenant and an owner for each job, both optional.
- Prometheus metrics and typed events.

Verified with Python 3.12 to 3.14 on SQLite, on Linux, macOS and Windows, and on PostgreSQL 17, MySQL
8.4 and SQL Server 2022, with and without Redis wake-ups.
