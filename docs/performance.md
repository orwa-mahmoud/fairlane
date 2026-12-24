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

On 23 December 2026, with Fairlane 0.1.0 and Python 3.12 on an Apple M1 Max, in two or three trials
each, with no CPU or memory limit and other programs running. A run started only while one write to
the disk took less than 4 ms. The servers ran in containers on the same machine: PostgreSQL 17,
MySQL 8.4 and SQL Server 2022. These figures show orders of magnitude, not limits. SQL Server ran
under processor emulation, so expect it to be faster on a real server.

Median and 95th percentile, from the call that submits a job to the start of its handler:

| Measurement | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| Start of a job submitted in the worker's process | 4 / 9 ms | 8 / 12 ms | 22 / 39 ms | 31 / 101 ms |
| The same from another process, 0.5 s poll | 488 / 566 ms | 8 / 14 ms | 468 / 553 ms | 489 / 586 ms |
| The same with Redis | 15 / 39 ms | 7 / 10 ms | 39 / 100 ms | 55 / 82 ms |
| Start for a second tenant behind 1,500 jobs, with a free place | 4 / 9 ms | 12 / 20 ms | 26 / 55 ms | 36 / 66 ms |
| The same without a free place | 87 / 110 ms | 85 / 111 ms | 85 / 120 ms | 73 / 207 ms |
| Start of a delayed job after its due time | 3 / 6 ms | 10 / 20 ms | 29 / 97 ms | 29 / 84 ms |

PostgreSQL wakes workers by itself, so Redis adds nothing there. On the others it replaces the wait
for the next poll.

The worker counted CPU and memory, kept a quarter of its room for each lane, and tenants took turns. In
this release that is `FAIRLANE_LANES=interactive:25%-100%,standard:25%-100%,heavy:25%-100%`.

The 1,500 jobs of the first tenant take 100 ms each. A
[limit for each tenant](workers.md#keep-a-place-free-for-the-next-tenant) of 15 of the 16 places keeps one free.

## Jobs a second

One worker with 16 places finished a backlog of jobs that each wait 20 ms. No worker with 16 places
can finish more than 800 of them a second.

| Jobs | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| As they are | 533 | 493 | 360 | 241 |
| Each reports its progress once | 514 | 485 | 321 | 242 |

Every start and every end of a job is stored durably.

## Deep queues

The median time of one scheduling round with 100,000 waiting jobs:

| Queue | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| One tenant | 0.4 ms | 1 ms | 4 ms | 8 ms |
| 1,000 tenants | 11 ms | 22 ms | 34 ms | 24 ms |
| Ordering keys with 100 jobs each | 4 ms | 9 ms | 13 ms | 81 ms |
| One ordering key with all jobs | 29 ms | 25 ms | 9 ms | 258 ms |

The servers had table statistics, which they gather by themselves soon after many jobs arrive. Before
that, a round with 1,000 tenants took up to 101 ms on PostgreSQL.

Finished jobs that are still kept do not slow a round down. After 100,000 jobs finish in one
transaction, MySQL needs a few seconds to clean up. On 16 December a round took up to 43 ms in that
time.

## Mixed load

Replies, bulk jobs, exports that hold 150 MiB, schedules and one large job ran together. 20,000 bulk
jobs were waiting, 6,000 on SQL Server. Both layouts had 4 CPUs, 4 GiB and 60 slots in total. Before
the runs the limit for 95% of replies was set to 130 ms.

| Database and layout | Reply median | Reply p95 | Trials within the limit |
| --- | --- | --- | --- |
| SQLite, one shared worker | 8 ms | 19 ms | 3 of 3 |
| SQLite, one worker per lane | 114 ms | 376 ms | 0 of 3 |
| PostgreSQL, one shared worker | 23 ms | 53 ms | 3 of 3 |
| PostgreSQL, one worker per lane | 8 ms | 21 ms | 3 of 3 |
| MySQL, one shared worker | 26 ms | 111 ms | 3 of 3 |
| MySQL, one worker per lane | 70 ms | 390 ms | 0 of 3 |
| MySQL with Redis, one shared worker | 24 ms | 93 ms | 3 of 3 |
| MySQL with Redis, one worker per lane | 23 ms | 97 ms | 3 of 3 |
| SQL Server, one shared worker | 63 ms | 268 ms | 0 of 3 |
| SQL Server, one worker per lane | 97 ms | 566 ms | 0 of 3 |
| SQL Server with Redis, one shared worker | 77 ms | 294 ms | 0 of 3 |
| SQL Server with Redis, one worker per lane | 49 ms | 164 ms | 0 of 3 |

The large job started within 4.1 seconds every time.

- **SQLite:** run one shared worker process.
- **PostgreSQL:** both layouts keep replies fast. A worker of its own for interactive work makes them
  faster still.
- **MySQL:** run one shared worker, or use Redis. Without Redis an interactive worker of its own waits
  for the next poll.
- **SQL Server:** give interactive work a worker of its own and use Redis when replies matter.

## Sustained load

On 16 December one worker process ran about 100 short jobs a second on PostgreSQL for ten minutes and
kept every finished job. Its memory stayed at 41 MiB and its CPU time grew evenly, by about 11
seconds a minute.
