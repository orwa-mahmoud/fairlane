# Changelog

## 0.3.0 (2026-12-28)

Fairlane connects to message brokers, helps to choose the size of a worker and sends traces. Run
`fairlane migrate` before you start the new workers. It adds tables.

What you may have to change:

- **Give each step of a job its own name.** A name used twice in one attempt raises an error. In a loop,
  put the number in the name.
- **A closed client refuses work** on all four databases, until it is entered again.
- **Hiding job data hides more.** The admin page also leaves out the text of the progress and of a
  `JobFailedError`, and an error search looks at the type only.

New:

- [A bridge](docs/brokers.md) turns messages from RabbitMQ, Apache Kafka, Amazon SQS or NATS JetStream into
  jobs, and tells other systems how jobs ended. A repeated message makes one job. A message that cannot
  become a job is kept with the reason. Fairlane itself still needs no broker.
- [`fairlane capacity`](docs/operations.md#choose-the-size-of-a-worker) shows what limits the queue and
  suggests how many jobs should run at once, or how much CPU and memory the workers need.
- [`OpenTelemetry()`](docs/workers.md#opentelemetry) puts each attempt into the trace of the request that
  started it.
- [The operations guide](docs/operations.md) has tested steps for an upgrade, a backup and a restore.
- A worker warns about a `FAIRLANE_` variable that it does not know, and suggests the right name.
- `FAIRLANE_REDIS_NAMESPACE` sets the Redis namespace for the command line.
- The type `All` is public, for the guard of an admin page.

Fixed:

- `client.changes()` reports every delayed job that starts to wait, also when more than 500 are due at
  once.
- The clean-up of the admin page has a field for every age, with the defaults of the command line.
- A lost worker leaves the list a day later, also when no new worker starts.
- MySQL 8.4 may refuse an unknown user with an error of its own. Fairlane then says to check the login.
- `fairlane[sqlserver]` needs mssql-python 1.20. On macOS, 1.19 can crash or hang a process that uses several
  connections at once.
- A retry wait below zero is not used. The retry policy decides, as for any other wait that is no time.

## 0.2.2 (2026-12-25)

On SQLite and SQL Server, a client that closes leaves no connection open: neither one that is still at
work at that moment, nor any other when the closing is cancelled. An SQLite address that names a file
which is no database leaves none open either.

## 0.2.1 (2026-12-25)

More than a hundred fixes. Settings, tables and the public interface stay as they are: install it and
restart the workers and the web application.

Jobs start when they should:

- A transaction that stays open, or a server that froze in the middle of one, holds up only the work
  that has to wait for it.
- Work is found behind a long line of jobs that cannot start: for lack of room, because of a limit or
  an ordering key, or because they are for other workers.
- Many delayed jobs that fall due at the same moment start at once.
- The next job of an ordering key starts as soon as an operator cancels or resolves the one before it.

Jobs run as often as they should:

- When systemd or another service manager stops a whole service, a running calculation job may finish
  within the time to drain.
- A handler that calls `sys.exit`, or whose own tasks were cancelled, ends as a failed attempt
  and follows the job's retry policy.
- `JobFailedError` and an uncertain outcome keep their meaning in a task group and in the database
  operations of a calculation job.
- A job that finishes while its worker stops, or while the database is away, keeps its result.
- Of several unrepeatable steps that run side by side, each one is remembered.
- The time limit of a calculation job counts from the start of its handler, not of its process.

Databases and Redis:

- Workers and clients leave a PostgreSQL or MySQL server that went silent or takes no more writes, for
  example after a failover. A Redis that went silent is noticed too.
- A submission in your own transaction on SQLite or SQL Server leaves the event loop free while it
  waits.
- A worker keeps its leases when a slow SQL Server takes long to open a connection.
- A worker on macOS can store several long texts at once on SQL Server.
- The [guide](docs/databases.md#pgbouncer-in-front-of-postgresql) says how to set up PgBouncer.

Operate a queue:

- Errors say what is wrong and what to do next: in settings, addresses and job definitions, on the
  command line, and when a client is closed or used in a second event loop.
- A closed client opens again when it is entered again, as the tests of a web application need it.
- `client.changes()` reports every change after a gap and after late commits, and `explain` names what
  really holds an overdue job.
- The admin page keeps what you typed when a request fails, goes on with many jobs after an outage and
  opens copied links again.

## 0.2.0 (2026-12-24)

A worker is set up with one number, or with its CPU and memory. **This release changes how workers
are set up**, so read [how to move from 0.1](#move-from-01-to-02) first.

What runs, and when:

- `FAIRLANE_JOBS_AT_ONCE=60` runs 60 jobs at once, first in, first out. With nothing set it is 50.
- `FAIRLANE_CPU_MILLICORES` and `FAIRLANE_MEMORY_MIB` run as many jobs as fit, with an order of lanes
  and turns between tenants. `auto` takes the size of the container or the server, and
  `FAIRLANE_PAUSE_ABOVE_MEMORY=85%` starts nothing new while more memory is really in use.
- Lanes with your own names: `FAIRLANE_LANES=replies:10-60,emails,reports:0-20` keeps 10 places free
  for replies and runs at most 20 reports. `FAIRLANE_COMPUTE_MAX=2` limits calculation jobs.
- One rule for each tenant sets its limit and its weight, and a function can choose it by the
  tenant's plan.
- `Worker(pick=...)` takes your own function for which job goes next, and `hold_after_seconds` takes
  one for how long a large job waits before room is collected for it.

Submit and find jobs:

- Pass a SQLAlchemy `AsyncSession` as `connection=` on PostgreSQL and MySQL.
- Cancel, run now, retry and resolve jobs inside your own transaction.
- `client.find` returns a job by its idempotency key, and `wait_for_key=False` does not wait for a
  key that another transaction is saving.
- `JobRegistry.describe` lets a web process submit jobs without loading the code that runs them.

Operate a queue:

- Run a job now that was saved for later: `fairlane run-now`, `client.run_now` or the button on the
  admin page.
- Errors have codes: `JobFailedError(code=...)`, `fairlane list --error-code` and a field on the page.
- `FAIRLANE_KEEP_ERROR_MESSAGES=true` keeps the message of every error for those who may see a job's
  data.
- `fairlane delete-tenant` deletes everything of one tenant.
- On PostgreSQL, `fairlane migrate --guard-user app --guard-setting app.tenant` lets the database
  itself show your application's user the rows of one tenant only.
- `cancel(generation=...)` leaves a job alone that a worker has started since you looked.
- A job that fails for good because its worker died is logged as an error and counted in
  `fairlane_lost_jobs_total`.
- The admin page and `fairlane workers` show the mode of each worker and what each lane uses.
- Workers of this release go on beside newer ones when an upgrade only adds to the tables.

Fixed:

- A retried or repeated job with an ordering key starts even when many later jobs of the same key have
  a higher priority. It could wait for ever.
- Payloads and results accept a `UUID` that came from a database driver, such as asyncpg's own type.
- A calculation job that waits for the limit of calculation jobs leaves CPU and memory to other work.

### Move from 0.1 to 0.2

1. Stop all 0.1 workers. They do not work with the new tables.
2. Install 0.2.0 everywhere the queue is used: in the web application, the workers, the admin page and
   where you run the commands. Then run `fairlane migrate`.
3. Set up the workers in the new way and start them.

Without any setting a worker now runs 50 jobs, first in, first out. It keeps no room for a lane, has no
limit for calculation jobs, and tenants do not take turns. Room and limits are one setting each. Turns
need CPU and memory.

| 0.1 | 0.2 |
| --- | --- |
| `--tasks 60` | `FAIRLANE_JOBS_AT_ONCE=60` or `--jobs-at-once 60` |
| `--processes 2` | `FAIRLANE_COMPUTE_MAX=2` or `--compute-max 2` |
| `--role shared` | Nothing. To keep room: `FAIRLANE_LANES=interactive:10-60,heavy:10-60` |
| `--role heavy` | `FAIRLANE_LANES=heavy:60-60` with 60 jobs at once |
| `tenant_limits={Lane.HEAVY: 1}` | `tenant_rule=TenantRule(lanes={"heavy": 1})` |
| `tenant_weights={"acme": 3}` | `tenant_rule=` a function that returns `TenantRule(weight=3)` for `acme` |

**A worker, before:**

```python
budget = WorkerBudget(limit=Resources(cpu_millicores=4000, memory_mib=4096, tasks=60, processes=2))
policy = SchedulingPolicy(tenant_limits={Lane.HEAVY: 1}, tenant_weights={"acme": 3})
worker = Worker(client, jobs, role=WorkerRole.shared(budget), policy=policy)
```

**After, with a number of jobs:**

```python
settings = Settings(jobs_at_once=60, lanes="interactive:10-60,heavy:0-10", compute_max=2)
policy = SchedulingPolicy(tenant_rule=TenantRule(jobs=20, lanes={"heavy": 1}))
worker = Worker(client, jobs, settings=settings, policy=policy)
```

**Or after, with CPU and memory,** which is the way to keep turns and weights:

```python
def rule_of(tenant: str | None) -> TenantRule:
    return TenantRule(weight=3 if tenant == "acme" else 1, lanes={"heavy": 1})


settings = Settings(
    cpu_millicores=4000,
    memory_mib=4096,
    lanes="interactive:25%-100%,standard:25%-100%,heavy:25%-100%",
)
worker = Worker(client, jobs, settings=settings, policy=SchedulingPolicy(tenant_rule=rule_of))
```

All of it is for the jobs now. 0.1 took 100 millicores, 128 MiB and a tenth of the rest for itself.

**A job, before and after.** With CPU and memory every job states both numbers. 0.1 took 50 millicores
and 32 MiB for a job that said nothing, and 1,000 millicores and 256 MiB for a calculation:

```python
# Before
@jobs.job("export", Export, demand=Resources(cpu_millicores=1000, memory_mib=600, tasks=1))
async def export(context: JobContext, export: Export) -> None: ...


# After
@jobs.job("export", Export, cpu_millicores=1000, memory_mib=600)
async def export(context: JobContext, export: Export) -> None: ...
```

**A plan for a server, before and after:**

```python
Deployment(host=host, workers=[(WorkerRole.shared(budget), 2)])
Deployment(host=host, workers=[(settings.capacity, 2)])
```

In the JSON of `fairlane workers`, `lanes` is a list with the name, the use, the kept room and the most
of each lane.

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
