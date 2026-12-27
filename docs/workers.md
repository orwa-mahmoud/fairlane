# Running workers

Run `fairlane worker app:jobs`, or start one in your own process:

```python
worker = Worker(client, jobs)
await worker.run()
```

A worker checks the tables first and stops with an error when they do not match its release.

The command writes warnings and errors to standard error. To see more, or to write them elsewhere, set up
Python's `logging` in the module that you name, for example with `logging.basicConfig(level=logging.INFO)`.
In a program of your own, give `logging.config.dictConfig` the entry `"disable_existing_loggers": False`.
Without it, Python silences the loggers of every package imported before, Fairlane's too.

With only the database set, a worker runs 50 jobs at once, first in, first out. No lane has room of its
own, no tenant has a limit, and nothing else needs a setting.

## How many jobs run at once

A worker uses one of two modes. What you set is what the jobs get: Fairlane takes nothing off.

| | Count jobs | CPU and memory |
| --- | --- | --- |
| Set | `FAIRLANE_JOBS_AT_ONCE` | `FAIRLANE_CPU_MILLICORES` and `FAIRLANE_MEMORY_MIB` |
| A job starts when | fewer than that many run | its CPU and its memory are both free |
| Next is | the first job in | the lane whose turn it is, then the tenant |
| Good for | jobs that are much alike, or mostly wait | small and large jobs together |

### Count jobs

```ini
FAIRLANE_JOBS_AT_ONCE=60
```

60 jobs run at once, whatever they are. The worker does not look at CPU or memory.

### CPU and memory

```ini
FAIRLANE_CPU_MILLICORES=4000
FAIRLANE_MEMORY_MIB=8192
```

Every job then says what it needs:

```python
@jobs.job("export", Export, cpu_millicores=1000, memory_mib=2048)
async def export(context: JobContext, payload: Export) -> None: ...
```

Four exports run at once, because the fifth finds no free CPU. There is no
maximum number of jobs. 1,000 millicores are one core. The amounts are used for planning: Fairlane does not measure a job and cannot
stop one that uses more, so give the container a limit as well. Leave some memory for the worker itself.
Measured on SQLite, its process used about 40 MiB before any job's own.

A worker that counts jobs ignores these amounts, so workers of both modes can share a queue.

### Take the size of the server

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

## Lanes

A lane is a name for a kind of work. `interactive`, `standard` and `heavy` are always there, and a job
that names none goes to `standard`. Add your own in `FAIRLANE_LANES` and name one on the job:

```python
@jobs.job("reply", Reply, lane="replies")
async def reply(context: JobContext, payload: Reply) -> None: ...
```

A lane can have two numbers: what is **always kept free** for it, and the **most** it may use. A lane
without numbers shares what is free. With `FAIRLANE_JOBS_AT_ONCE=60`:

| `FAIRLANE_LANES` | What happens |
| --- | --- |
| `replies:10-60,emails,reports:0-20` | 10 places always wait for replies. At most 20 reports run. Emails share what is free |
| `interactive:10-60,heavy:0-10` | The same for the lanes that are always there |
| `platform:2-10` | Jobs of your own, without a tenant, always have 2 places in their lane |
| `heavy:0-0` | This worker never runs heavy jobs |
| `replies:60-60` | This worker runs replies only |
| `replies,emails,interactive:0-0,standard:0-0,heavy:0-0` | This worker runs replies and emails, and they share it |

With CPU and memory the numbers are percents of both: `replies:20%-100%,emails,reports:0%-40%`.

Kept room stays free while its lane has no work, because a running job is never stopped to give it back.
Nothing is kept unless you ask for it, so long jobs can fill a worker. All workers of a queue should
name the same lanes: a worker does not start when one of its jobs names a lane that it does not know.

### Several workers

A lane that must never wait can have a worker of its own. One process can run several, each with its own
settings:

```python
replies = Worker(client, jobs, settings=Settings.load(jobs_at_once=20, lanes="replies:20-20"))
others = Worker(client, jobs, settings=Settings.load(jobs_at_once=40, lanes="replies:0-0"))
```

Which layout is better depends on the database. See the [measurements](performance.md#mixed-load).

`Deployment(host=..., workers=[(settings.capacity, 2)])` checks that the CPU and memory of planned
workers fit their host. `require_room_for(jobs.demands)` checks that a worker could run every job, and
says why when none could.

## Calculation jobs

A job with [`profile=Profile.COMPUTE`](jobs.md#cpu-work) runs in a process of its own. Use it for work
that keeps a processor busy, such as drawing a PDF or reading a large file. Work that waits for a
database or another service does not need it.

These jobs count like all others. To run fewer of them at once, set a most:

```ini
FAIRLANE_JOBS_AT_ONCE=60
FAIRLANE_COMPUTE_MAX=2
```

60 jobs run at once, and at most 2 of them are calculations. With CPU and memory it is a percent of both,
such as `50%`. When a worker counts jobs and has calculation jobs without a most, it logs how many
processes it may start.

## Who goes next

| | Count jobs | CPU and memory |
| --- | --- | --- |
| 1 | The highest priority | The first lane in the order below |
| 2 | The first job in | The tenant that runs the least in that lane, for its weight |
| 3 | | The highest priority of that tenant, then its first job in |

In both, a waiting job rises one step of priority every 5 seconds (`aging_seconds`), so none waits for
ever. A job that may not start now, because of its lane, its tenant's limit, its
[ordering key](jobs.md#submit-a-job) or the room, is passed over, and the next one is tried. The order never
touches a running job.

**When jobs are counted**, lanes and tenants play no part in the order. One tenant with 1,000 jobs goes
before a tenant that comes later, unless you [limit what each tenant may run](#what-each-tenant-gets).

**With CPU and memory**, tenants take turns without any setting. A tenant that runs nothing in a lane goes
before every tenant that does, so a long backlog does not hold up the others. Jobs without a tenant take
their turn together, like one tenant. The order of lanes is `interactive`, then your own as you wrote
them, then `standard`, then `heavy`. Naming one of these in the list moves it:

| `FAIRLANE_LANES` | Order |
| --- | --- |
| `replies,emails` | interactive, replies, emails, standard, heavy |
| `replies,standard,emails` | interactive, replies, standard, emails, heavy |

A lane that has started nothing for 30 seconds gets a turn before the lanes in front of it.

This holds as long as running jobs end. Give jobs a `timeout_seconds`.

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

### Keep a place free for the next tenant

A worker starts as many jobs at once as it has places. When one tenant fills them all, a job of another
tenant waits until one of them ends, in both modes. To let it start at once, allow each tenant fewer
running jobs than your workers have places together. Here one worker has 16:

```python
policy = SchedulingPolicy(tenant_rule=TenantRule(jobs=15))
worker = Worker(client, jobs, policy=policy)
```

The limit counts jobs at work. A place is free the moment a job's work ends, and the end is saved
right after. For that moment a list of running jobs can show more than the limit.

Behind 1,500 waiting jobs of 100 ms, the job of a second tenant then [started](performance.md) after 12 ms
instead of 85 ms on PostgreSQL. The free place stays unused while only one tenant has work.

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
- A job held back by the most of its lane, or of calculation jobs, keeps room under that limit only.
  The other lanes use the rest.
- It does not change the order. A lane that started nothing for 30 seconds gets a turn before the
  lanes in front of it. A number changes that time too, a function does not.
- It has no effect on a worker that only counts jobs, because there every free place fits the next job.

## Refused at start

A worker with settings that do not fit together does not start, and says what to change:

| Settings | Message |
| --- | --- |
| `jobs_at_once=60, cpu_millicores=4000` | Set jobs_at_once, or cpu_millicores and memory_mib, but not both. |
| `cpu_millicores=4000` alone | Set memory_mib too. A worker needs both its CPU and its memory. |
| `lanes="replies:10"` | Write what is always kept free and the most it may use, as two numbers of jobs, such as replies:10-60, or the name alone. |
| `lanes="replies:20-10"` | lanes has 'replies:20-10', which keeps more than its most. |
| `jobs_at_once=50, lanes="replies:40-50,emails:20-50"` | lanes keeps more free than the worker has. Lower the first number of some lanes. |
| A job with `lane="reports"`, and no such lane | These jobs name a lane that is not in the settings: export (reports). |
| CPU and memory, and a job that states none | These jobs do not say what they need: export. |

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

Each can be passed to `Settings(...)` or set as a variable. A value in code wins, and an empty
variable counts as not set.

When a worker starts, it warns about each `FAIRLANE_` variable that Fairlane does not know, and
says that the variable has no effect. The warning names the variable and never shows its value.
The worker still starts. A name close to a real one is suggested.

| Variable | Default | Meaning |
| --- | --- | --- |
| `FAIRLANE_JOBS_AT_ONCE` | 50 | How many jobs run at once, [first in, first out](#count-jobs) |
| `FAIRLANE_CPU_MILLICORES` | not set | The CPU for the jobs, or [`auto`](#take-the-size-of-the-server) |
| `FAIRLANE_MEMORY_MIB` | not set | The memory for the jobs, or `auto` |
| `FAIRLANE_PAUSE_ABOVE_MEMORY` | not set | The percent of memory in use above which nothing new starts |
| `FAIRLANE_LANES` | not set | Your own [lanes](#lanes), and what each lane gets |
| `FAIRLANE_COMPUTE_MAX` | not set | The most [calculation jobs](#calculation-jobs) at once |
| `FAIRLANE_LEASE_SECONDS` | 30 | How long a job stays with a silent worker |
| `FAIRLANE_POLL_SECONDS` | 1 | How often an idle worker looks at the queue |
| `FAIRLANE_DRAIN_SECONDS` | 30 | How long a stopping worker waits for its jobs |
| `FAIRLANE_POOL_SIZE` | 5 | The most connections of one client |
| `FAIRLANE_DATABASE_WAIT_SECONDS` | 10 | How long to wait for a lock or a connection |
| `FAIRLANE_JOBS_AHEAD` | 0 | How many jobs a worker without a free place [takes ahead](#take-jobs-ahead) |
| `FAIRLANE_REPORT_SECONDS` | 10 | How often a worker reports its load |
| `FAIRLANE_MAX_PAYLOAD_BYTES` | 65536 | The largest payload or result, and about the most that one [operation of a calculation job](jobs.md#cpu-work) takes or returns |
| `FAIRLANE_KEEP_ERROR_MESSAGES` | false | Whether [the text of every error](jobs.md#retries) is stored |

The command line also reads `FAIRLANE_REDIS_URL` and `FAIRLANE_REDIS_NAMESPACE` for [Redis
wake-ups](databases.md#redis). The namespace is `default` when that variable is empty or not set.
Processes that share a queue need the same namespace.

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
`fairlane_waiting_jobs` covers only the jobs next in line that the worker has just looked at. For the
length of the queue, use `client.counts(tenant=ALL)`.

Serve the text from your own endpoint. Labels are kinds, lanes, outcomes, reasons and workers, never
tenants or ids. An observer can also be your own function that receives typed events, with the
correlation id for traces. Observers run in the background: a slow one loses events, which are
counted, and never delays a job.

## OpenTelemetry

```python
from fairlane import OpenTelemetry, Worker

worker = Worker(client, jobs, observers=[OpenTelemetry()])
```

This needs `fairlane[opentelemetry]`. Set up the tracer, the meter, the exporter, the endpoint and
the sampling with the OpenTelemetry SDK of your application. Fairlane only uses the API.

Each attempt is one span, from its start to its end. If the `correlation_id` of the job is a W3C
`traceparent`, the span joins that trace. Any other value is an attribute of the span. A wrong
value is ignored. The span carries the kind, the lane, the attempt, the outcome and the job id.
The tenant and the owner stay off unless you pass `include_tenant=True` or `include_owner=True`.
Payloads, results and error texts are never recorded.

The metrics use the same kinds, lanes and limits as `Metrics`. Their names follow OpenTelemetry,
for example `fairlane.attempts` and `fairlane.start_delay`. Job ids, tenants and owners never
become metric attributes.
