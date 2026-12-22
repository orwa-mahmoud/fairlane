# Performance

Measure on your own machine, database and workload:

```sh
uv run python -m benchmarks run waits --concurrency 16 --jobs 400
uv run python -m benchmarks run mixed-shared --queue-depth 12000
uv run python -m benchmarks run steps --engine postgres --queue-depth 10000
uv run python -m benchmarks show benchmark-results/waits-sqlite-16.json
uv run python -m benchmarks compare before.json after.json
```

A result keeps every raw sample with its seed, options, revision, machine and versions. A trial that
misses a sample is named and left out. p95 needs 20 samples and p99 needs 100. `steps` shows where
the time of one job goes: every call of the store, its statements, its commits and the processor.

## What was measured

On 16 December 2026, with Fairlane 0.1.0 and Python 3.12 on an Apple M1 Max, in two or three trials
each, with no CPU or memory limit and other programs running. The servers ran in containers on the
same machine: PostgreSQL 17, MySQL 8.4 and SQL Server 2022. These figures show orders of magnitude,
not limits. SQL Server ran under processor emulation, so expect it to be faster on a real server.

Median and 95th percentile:

| Measurement | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| Start of a job submitted in the worker's process | 4 / 9 ms | 16 / 25 ms | 33 / 87 ms | 57 / 99 ms |
| The same from another process, 0.5 s poll | 473 / 562 ms | 16 / 31 ms | 457 / 548 ms | 459 / 571 ms |
| The same with Redis | 21 / 52 ms | 15 / 24 ms | 66 / 162 ms | 80 / 111 ms |
| Start for a second tenant behind 1,500 jobs | 11 / 32 ms | 30 / 42 ms | 59 / 206 ms | 88 / 192 ms |
| Start of a delayed job after its due time | 5 / 9 ms | 17 / 54 ms | 27 / 92 ms | 104 / 350 ms |

PostgreSQL wakes workers by itself, so Redis adds nothing there. On the others it replaces the wait
for the next poll.

With 16 slots, a backlog of jobs that each wait 20 ms finished at 289 to 579 jobs a second on
SQLite, 272 on PostgreSQL, 107 on MySQL and 68 on SQL Server. Every start and every end of a job is stored durably. On
this MySQL one such commit took about 4 ms.

## Deep queues

The median time of one scheduling round with 100,000 waiting jobs:

| Queue | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| One tenant | 1 ms | 3 ms | 6 ms | 10 ms |
| 1,000 tenants | 11 ms | 24 ms | 29 ms | 28 ms |
| Ordering keys with 100 jobs each | 4 ms | 15 ms | 28 ms | 75 ms |
| One ordering key with all jobs | 28 ms | 31 ms | 9 ms | 252 ms |

Finished jobs that are still kept do not slow a round down. After 100,000 jobs finish in one
transaction, MySQL needs a few seconds to clean up, and a round took up to 43 ms in that time.

The PostgreSQL figures are with table statistics, which it gathers by itself. Right after 100,000
jobs arrived at once, a round took up to 152 ms.

## Mixed load

Replies, 6,000 to 12,000 bulk jobs, exports that hold 150 MiB, schedules and one large job ran
together. Both layouts had 4 CPUs, 4 GiB and 60 slots in total. Before the runs the limit for 95% of
replies was set to 130 ms.

| Database and layout | Reply median | Reply p95 | Trials within the limit |
| --- | --- | --- | --- |
| SQLite, one shared worker | 22 ms | 41 ms | 3 of 3 |
| SQLite, one worker per lane | 165 ms | 452 ms | 0 of 3 |
| PostgreSQL, one shared worker | 44 ms | 123 ms | 1 of 3 |
| PostgreSQL, one worker per lane | 13 ms | 58 ms | 2 of 3 |
| MySQL, one shared worker | 195 ms | 1,212 ms | 0 of 3 |
| MySQL, one worker per lane | 74 ms | 424 ms | 0 of 3 |
| MySQL with Redis, one shared worker | 172 ms | 630 ms | 0 of 3 |
| MySQL with Redis, one worker per lane | 53 ms | 131 ms | 2 of 3 |
| SQL Server, one shared worker | 371 ms | 851 ms | 0 of 3 |
| SQL Server, one worker per lane | 160 ms | 3,412 ms | 0 of 3 |
| SQL Server with Redis, one worker per lane | 59 ms | 152 ms | 0 of 3 |

The large job started within 3.7 seconds every time. One trial of SQL Server with one worker per lane
ran while the machine was much busier, which raised its 95th percentile. An earlier series on SQLite,
on a busier machine, kept the limit in 4 of 6 trials with a shared worker.

- **SQLite:** run one shared worker process.
- **PostgreSQL:** give interactive work a worker of its own when replies matter.
- **MySQL and SQL Server:** give interactive work a worker of its own and use Redis, which wakes it at
  once. Without Redis a reply waits for the next poll.

## Sustained load

One worker process ran about 100 short jobs a second on PostgreSQL for ten minutes and kept every
finished job. Its memory stayed at 41 MiB and its CPU time grew evenly, by about 11 seconds a minute.
