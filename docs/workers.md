# Running workers

Run `fairlane worker app:jobs`, or start one in your own process:

```python
worker = Worker(client, jobs, role=WorkerRole.shared(budget))
await worker.run()
```

A worker checks the tables first and stops with an error when they do not match its release.

## Lanes

A job belongs to a lane: `INTERACTIVE` for work someone is waiting for, `STANDARD`, or `HEAVY`.
Priority orders one tenant's jobs inside a lane. It never moves a job to another lane or ahead of
another tenant.

## Budgets

Tell a worker what its container may use:

```python
budget = WorkerBudget(limit=Resources(cpu_millicores=4000, memory_mib=4096, tasks=60, processes=2))
```

Fairlane subtracts 100 millicores and 128 MiB for the worker itself and keeps 10% free. A job
starts only when its CPU, memory, task slot and process slot are all free. On the command line use
`--cpu-millicores`, `--memory-mib`, `--tasks` and `--processes`.

Measured on SQLite, a worker process used about 40 MiB before any job's own memory, and an export
that filled 150 MiB used 182 MiB in its child process.

## Fit a worker to its server

With `auto` a worker takes the whole server, so a bigger server runs more jobs and nobody changes a
number:

```ini
FAIRLANE_CPU_MILLICORES=auto
FAIRLANE_MEMORY_MIB=auto
FAIRLANE_PAUSE_ABOVE_MEMORY=85%
```

`auto` is the CPU and memory limit of the container, or the size of the computer when there is no
limit. The worker reads it once, when it is made, and says what it found. One of the two can be a
number. Nothing is taken off for the worker itself or for other programs. Set numbers to leave them
some.

**Use `auto` for one worker per container.** Each one takes the whole server. A second one in the same
process is refused. Two processes in one container do not know of each other, so give those numbers.

Fairlane plans with the memory that a job states and cannot stop a job that uses more.
`FAIRLANE_PAUSE_ABOVE_MEMORY` looks at the memory that is really in use on the server or in the
container, before each round of starts. Above the percent nothing new starts, even when the
calculation says there is room. Running jobs go on, and new ones start when memory is free again.

- It works with `auto` and with numbers, and not on a worker that counts jobs. When it is not set, the
  memory in use is never read.
- File cache that the system frees by itself does not count as in use.
- Jobs that start together have not used their memory yet, so they are not held back. State what a job
  really needs, and leave some room above the percent.
- `fairlane explain`, `fairlane workers` and the admin page say when jobs wait for it, and the log does
  at most once a minute.

When a size or a use that you asked for cannot be read, the worker does not start and says why. That is
so in a Windows container with a limit: set numbers there. When the use cannot be read later, nothing
new starts until it can.

To check jobs against a server before you start, name its size:
`settings.for_server(Resources(cpu_millicores=2000, memory_mib=4096)).capacity`.

## Roles

- **A shared worker** serves every lane. Each lane is guaranteed a quarter of the CPU, the memory
  and the slots, and the rest goes to whoever needs it. A guarantee that is not in use stays free,
  because running jobs are never interrupted.
- **A dedicated worker** gives everything to one lane: `WorkerRole.dedicated(Lane.HEAVY, budget)` or
  `--role heavy`.

Which one is better depends on the database. In the [measurements](performance.md#mixed-load) a
worker of its own made replies faster on PostgreSQL, and on SQL Server with Redis. It made them slower
on SQLite, where processes take turns on the single write lock, and on MySQL and SQL Server without
Redis, where it waits for the next poll.

`Deployment(host=..., workers=[(settings.capacity, 2)])` checks that the CPU and memory of planned
workers fit their host. `require_room_for(jobs.demands)` checks that a worker could run every job, and
says why when none could.

## Fairness

Inside a lane the tenant with the fewest running jobs goes first, and level tenants take turns. A
noisy neighbor with a long backlog therefore does not hold up the other tenants.
Jobs without a tenant take their turn together, like one tenant.
A [tenant rule](#what-each-tenant-gets) sets weights and limits. Waiting raises a job's priority step by
step. After 30 seconds the job whose turn it is may collect capacity as other jobs end, so small
jobs cannot pass a large one for ever.

This holds as long as running jobs end. Give jobs a `timeout_seconds`.

A worker starts as many jobs at once as it has free places. When one tenant fills them all, a job of
another tenant waits until one of them ends. To let it start at once, keep a place free: allow each
tenant fewer running jobs than your workers have places together. Here one worker has 16.

```python
policy = SchedulingPolicy(tenant_rule=TenantRule(jobs=15))
worker = Worker(client, jobs, policy=policy)
```

The limit counts jobs at work. A place is free the moment a job's work ends, and the end is saved
right after. For that moment a list of running jobs can show more than the limit.

Behind 1,500 waiting jobs of 100 ms, the job of a second tenant then started after 12 ms instead of
85 ms on PostgreSQL. The free place stays unused while only one tenant has work.

## What each tenant gets

One rule holds the share and the limits of a tenant. Give the same to all of them, or a function
that returns the rule of each, for example by plan:

```python
FREE = TenantRule(jobs=2)
PRO = TenantRule(weight=10, jobs=20)
plans = {"acme": "pro"}


def rule_of(tenant: str | None) -> TenantRule:
    return PRO if plans.get(tenant) == "pro" else FREE


worker = Worker(client, jobs, policy=SchedulingPolicy(tenant_rule=rule_of))
```

| Field | What it sets | Works with |
| --- | --- | --- |
| `jobs` | The most jobs at once, over all lanes | Both modes |
| `lanes={"reports": 1}` | The most jobs at once in one lane | Both modes |
| `cpu_millicores`, `memory_mib` | The most its running jobs may state together | CPU and memory |
| `weight` | Its share when tenants compete, 1 if not set | CPU and memory |

Limits count the running jobs on all workers together, so give all workers the same rule. What is not
set has no limit. A worker that counts jobs refuses a limit of CPU or memory, and gives no turns, so
a weight changes nothing there.

- **The function must be quick and must not ask a database.** Workers call it in every look at the
  queue, and everything else in the process waits meanwhile. Keep the plans in memory, as above, and
  refresh them from a task of your own.
- A new plan counts from the next start. Running jobs go on.
- Jobs without a tenant share one rule. The function gets `None` for them.
- When the function raises an error for a tenant, nothing of that tenant starts until it works again.
  The worker logs the error once, and the other tenants go on.
- A job that alone needs more than its tenant may use never starts. `client.explain()` says so.
- When a large job has waited 30 seconds for CPU or memory of its tenant, smaller jobs of that tenant
  let it go first.

## Your own order

Pass `pick=` to decide yourself which waiting job goes first. It works in both modes:

```python
def newest_first(waiting: Sequence[WaitingJob]) -> Iterable[WaitingJob]:
    return sorted(waiting, key=lambda job: job.sequence, reverse=True)


worker = Worker(client, jobs, pick=newest_first)
```

The function gets plain facts about each job, such as its tenant, kind, lane, priority and how long
it has waited, but not its payload. It returns the jobs in the order you want.

- It decides only the order, so the order of lanes, the turns and weights of tenants, and priority
  no longer apply. Room, lane numbers, limits and ordering keys do. When a job may not start, the
  next one in your order is tried.
- It sees a short list and not the whole queue. The list is chosen by priority and age, so in a long
  queue the newest job may not be on it yet.
- A job you leave out comes after the others. A job you return twice counts once.
- With CPU and memory, room is collected for the first job in your order that does not fit and has
  waited [`hold_after_seconds`](#room-for-large-jobs). Jobs you put before it may still take the room.
- When the function raises an error, the worker logs it in full and uses the usual order until the
  function works again.
- It is called often and the worker waits for it. Keep it quick, and do not ask a database in it.

## Room for large jobs

With CPU and memory, small jobs could take every bit of room before a large job ever fits. So once a
job has waited 30 seconds and it is its turn, the worker keeps the room that running jobs leave until
the job fits. `hold_after_seconds` changes this time, for all jobs or for each one:

```python
def hold_time(job: WaitingJob) -> float:
    return 600 if job.kind == "monthly_report" else 5


policy = SchedulingPolicy(hold_after_seconds=hold_time)
worker = Worker(client, jobs, policy=policy)
```

The function gets the same facts about a job as [your own order](#your-own-order) and returns seconds
greater than zero. A short time starts large jobs sooner and leaves room unused more often.

- It is called often and the worker waits for it. Keep it quick, and do not ask a database in it.
- When it raises an error or returns something that is not a time, the worker logs the full error, at
  most once a minute, and uses 30 seconds for that job.
- It does not change the order. A lane that started nothing for 30 seconds gets a turn before the
  lanes in front of it. A number changes that time too, a function does not.
- It has no effect on a worker that only counts jobs, because there every free place fits the next job.

## Take jobs ahead

A worker whose places are all taken looks at the queue again when a job ends. With
`FAIRLANE_JOBS_AHEAD=32` it takes up to 32 jobs before that, and each starts the moment a place is
free. The default is 0.

**Use it for many short jobs**, where asking the database for the next one takes longer than the
job. Nothing is stored less safely and no job runs more often. There is a price:

- Another worker cannot run a job that this one has taken, even while it has a free place. Behind
  long jobs that can take long, so leave this off for them.
- An urgent job that is submitted now starts after the jobs already taken. A tenant that arrives now
  waits for them too.
- When a worker dies, the jobs it had taken wait until their leases end, and that counts as an
  attempt. A job on its last attempt is never taken ahead.
- A job that was taken shows as running before it starts.

On 23 December 2026, on PostgreSQL in containers, 64 jobs ahead raised jobs without work from
1,806 to 2,270 a second and jobs of 20 ms from 526 to 554. A second tenant then waited 184 ms instead of 63 ms.

With one worker, short jobs and neither tenants nor priorities, there is little to lose. Jobs taken
ahead count towards a tenant's limit, so a tenant at its limit gains nothing.

## Leases

A running job is leased to its worker for 30 seconds and renewed every 10. If the worker dies,
another takes the job over when the lease ends. A worker that cannot renew stops the job, because
another may have started it. Nothing it does afterwards can change the job in Fairlane, but an
effect in another system cannot be recalled.

When no worker is left, the job waits for the next one. Until then `job.worker_lost_at` says when its
lease ended, and `client.changes()` tells of the loss.

If the lost attempt was the last one, the job fails for good. If it was in a step that must not
repeat, the job becomes `uncertain`. The worker that finds it logs an error with the job's id, kind
and number of attempts, and sends a `JobLost` event to its [observers](#metrics-and-events).

## Shutdown

`worker.stop()`, SIGTERM or Ctrl-C stops intake and lets running jobs finish for up to 30 seconds.
Jobs still running then are given back without using up an attempt. A second signal stops at once.
Give the container a grace period longer than `FAIRLANE_DRAIN_SECONDS`.

Windows has no SIGTERM. Send Ctrl-Break to a worker's process group instead.

## Settings

Each can be passed to `Settings(...)` or set as a variable. A value in code wins.

| Variable | Default | Meaning |
| --- | --- | --- |
| `FAIRLANE_LEASE_SECONDS` | 30 | How long a job stays with a silent worker |
| `FAIRLANE_POLL_SECONDS` | 1 | How often an idle worker looks at the queue |
| `FAIRLANE_DRAIN_SECONDS` | 30 | How long a stopping worker waits for its jobs |
| `FAIRLANE_POOL_SIZE` | 5 | The most connections of one client |
| `FAIRLANE_DATABASE_WAIT_SECONDS` | 10 | How long to wait for a lock or a connection |
| `FAIRLANE_JOBS_AHEAD` | 0 | How many jobs a worker without a free place [takes ahead](#take-jobs-ahead) |
| `FAIRLANE_REPORT_SECONDS` | 10 | How often a worker reports its load |
| `FAIRLANE_MAX_PAYLOAD_BYTES` | 65536 | The largest payload or result |
| `FAIRLANE_KEEP_ERROR_MESSAGES` | false | Whether [the text of every error](jobs.md#retries) is stored |

## Metrics and events

```python
metrics = Metrics()
worker = Worker(client, jobs, observers=[metrics])
text = metrics.prometheus()
```

`fairlane_worker_info` names each worker's mode. `fairlane_capacity` and `fairlane_reserved` say how
full it is, `fairlane_lane_kept` and `fairlane_lane_most` what each lane gets, and
`fairlane_compute_most` and `fairlane_compute_reserved` the same for calculation jobs. The label
`resource` is `tasks` for a worker that counts jobs, or `cpu_millicores` and `memory_mib`.

Serve the text from your own endpoint. Labels are kinds, lanes, outcomes, reasons and workers, never
tenants or ids. An observer can also be your own function that receives typed events, with the
correlation id for traces. Observers run in the background: a slow one loses events, which are
counted, and never delays a job.
