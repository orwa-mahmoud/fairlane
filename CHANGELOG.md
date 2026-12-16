# Changelog

## 0.1.0 (unreleased)

Background jobs for asyncio in the database your application already uses.

- Submit jobs inside your own transaction, with repeatable requests and ordered work per key.
- Lanes with guaranteed CPU, memory and slots. Tenants take turns, and large jobs always get room.
- Retries, time limits, cancellation, recovery from lost workers, and steps that must not repeat.
- CPU work in child processes, recurring jobs with time zones, and cleanup by age.
- The `fairlane` command to run workers and to find, explain and repair jobs.
- Prometheus metrics and typed events.

Verified on SQLite with Python 3.12 to 3.14. The PostgreSQL, MySQL and SQL Server adapters and Redis
wake-ups are included and not yet verified against real servers.
