# Performance

Measure on your own machine, database and workload:

```sh
uv run python -m benchmarks run waits --concurrency 16 --jobs 400
uv run python -m benchmarks run mixed-shared --queue-depth 12000
uv run python -m benchmarks show benchmark-results/waits-sqlite-16.json
uv run python -m benchmarks compare before.json after.json
```

A result keeps every raw sample with its seed, options, revision, machine and versions. A trial that
misses a sample is named and left out. p95 needs 20 samples and p99 needs 100.

## What was measured

SQLite on an Apple M1 Max with Python 3.12, three trials each, no CPU or memory limit, while other
programs were using the machine. These figures show orders of magnitude, not limits. No figures
exist yet for the other databases.

| Measurement | Median | p95 |
| --- | --- | --- |
| Start of a job submitted in the worker's process | 7 ms | 11 ms |
| Start of a job submitted by another client, with a 0.5 s poll | 500 ms | 591 ms |
| Start for a second tenant behind 1,500 jobs of the first | 11 ms | 32 ms |
| Start of a delayed job after its due time | 5 ms | 9 ms |

A backlog of jobs that each wait 20 ms finished at 37 jobs a second with one slot, 152 with 4, and
between 289 and 579 with 16, depending on what else the machine was doing.

A scheduling round took under 1 ms for one tenant with 1,500 or with 100,000 waiting jobs, and 9 ms
with 1,000 tenants. One shape grows with its length: a single ordering key with 100,000 waiting jobs
took 98 ms a round.

## Mixed load

Replies, 12,000 bulk jobs, exports that hold 150 MiB, schedules and one large job ran together. Both
layouts had 4 CPUs, 4 GiB and 60 slots in total. Before the runs the limit for 95% of replies was
set to 130 ms.

| Layout | Reply median | Trials within the limit | Worst p95 |
| --- | --- | --- | --- |
| One shared worker | 27 to 29 ms | 4 of 6 | 955 ms |
| One worker per lane | 80 to 177 ms | 0 of 6 | 1,915 ms |

The large job started within 3.2 seconds every time. On SQLite prefer one shared worker.
