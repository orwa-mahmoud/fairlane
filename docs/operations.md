# Operating a queue

Every command reads `FAIRLANE_DATABASE_URL` or `--database`. Put `--json` before the command for
output that other programs can read. Each command is also a method of `Client`.

## Use the admin page

```sh
export FAIRLANE_UI_PASSWORD='a long password of yours'
fairlane ui
```

Open `http://127.0.0.1:8000/` and log in as `admin`. The page lists jobs, schedules and workers, shows
the progress and the history of a job, and has a button for each repair on this page, for one job or
for a whole list. It needs `fairlane[ui]`.

- `FAIRLANE_UI_USER` sets another name. `--host 0.0.0.0` listens on every address, and `--port` sets
  the port.
- `--live sse` shows changes within about a second. Without it an open page asks every few seconds.
- `FAIRLANE_UI_DISABLED=change_schedule,add_schedule,run_schedule` switches actions off for
  everybody. Without it the admin can change when jobs run, add times and run one now.
- `--hide-data` keeps payloads, results, [kept error messages](jobs.md#retries) and the texts a
  handler wrote out of every answer: the text of the progress and of a `JobFailedError`. The
  percent, the type of the error and its code stay visible. The page says that a text is hidden.
- The password travels with each request, so put a proxy with HTTPS in front of a page that others
  can reach. Let the proxy pass the `Host` header on, with its port. Otherwise the page loads, and its
  buttons can be refused as requests of another website.
- To use your own login and rules, mount the page
  [in your own app](https://fairlane.orwamahmoud.com/features/admin-page-in-your-app/).

The page asks your guard before each request. It returns the name of the user, or None to refuse. Here
a login proxy sets `x-user`. Read a header only when the proxy replaces what a visitor sends:

```python
from fairlane import All
from fairlane.ui import Action, Request


async def guard(
    request: Request, action: Action, tenant: str | All | None, owner: str | All | None
) -> str | None:
    user = request.header("x-user")
    if user == "admin":  # Sees every tenant, for which the page asks with ALL.
        return user
    return user if tenant == "acme" and action is Action.VIEW else None
```

## Find out why a job is not running

```sh
fairlane explain JOB_ID --tenant acme
```

| Reason | What to do |
| --- | --- |
| `delayed` | Nothing. `starts_after` says when it is due |
| `ordering` | Look at the job in `blocked_by` |
| `queued` | Nothing. Other work goes first |
| `busy`, `protected` | Wait, or add workers. `short_of` names the scarce resource |
| `lane_limit` | Wait, or raise the second number of the lane in `FAIRLANE_LANES` |
| `compute_limit` | Wait, or raise `FAIRLANE_COMPUTE_MAX` |
| `memory_in_use` | Wait, or raise the `memory_mib` that jobs state to what they really use |
| `tenant_limit` | Wait, or raise the tenant's limit |
| `over_tenant_limit` | Raise the tenant's limit, or cancel the job: it alone needs more |
| `tenant_rule_failed` | Look in the worker's log and repair your `tenant_rule` function |
| `unschedulable` | Start a worker with more room for the job or its lane, or cancel the job |
| `no_handler` | Deploy a worker with this kind and payload version |
| `unserved_lane`, `no_worker` | Start a worker for the lane |
| `worker_lost` | Start a worker if none runs, or cancel the job |

`fairlane workers` lists workers with their mode, their load and the numbers of their lanes. The load is
in jobs, or in CPU and memory, whichever the worker counts. `lost` means that a worker stopped reporting.

The job of a lost worker counts as `running` until another worker takes it over. The admin page and
`fairlane list` show it as "worker lost", and `worker_lost_at` in its JSON says since when.

## Choose the size of a worker

```sh
fairlane capacity
fairlane capacity --jobs-at-once 8
fairlane capacity --cpu-millicores 2000 --memory-mib 4096
fairlane capacity --record demand.json
fairlane capacity --replay demand.json
```

The command is read-only. It never changes a worker. For each kind of job, at most 100 of them and
the rest as `other`, and for each lane, it shows the window, how many attempts it saw, running time,
waiting time and attempts a minute. What was observed stands beside what a job reserves. The two are
never mixed. Jobs in `retrying` whose time has come wait too, and the report counts them.

A calculation job also shows the CPU time of its child process. The memory shown is the highest that
child process had needed so far. A child is reused, so a light kind may show the peak of a heavier
job that ran earlier in the same child. An async job runs on the worker, so the CPU of one such job
is not measured. The worker process itself is measured.

Each worker shows how full it is, what is left, its peak, its process CPU and memory, and its database
connections. Then the report names what limits the queue now, and suggests both ways to set up a
worker: a number of jobs, or CPU and memory. The suggestion is for all workers of the queue together.
Each kind needs its attempts a second times its average running time. Headroom is given once. The
result is never smaller than the largest single job. Each assumption is written out. When jobs
reserved no CPU, the report does not invent a CPU size. When jobs wait, more arrives than the workers
finish, and the size is the least.

Fewer than 20 attempts of a kind are too little seen: the report gives a range, not a typical time
and not a single size from those attempts. `--jobs-at-once`, or `--cpu-millicores` with
`--memory-mib`, asks what that size would do. A size in which a seen job can never fit is refused
and names the job. The refusal uses what the job reserves. A reused child's memory peak is not
that. The suggested memory may keep the larger of that peak and the reservation. Asking for the
other way to set up a worker says that the workers now count a different resource. A role split is
said only when one lane waited at least one second and at least five times as long as the faster
lane. The waits compared are the typical waits and the waits of now.

When the newest 10,000 attempts do not fill the hour, the window starts at the oldest attempt that
was read, and the rates use that shorter window.

`--record` writes the sums: kinds, workers, waiting by kind and lane, and the window. `--replay`
answers from that file with no database. The file holds no tenant, job id or payload.

In code, `await client.capacity()` returns the same report.

One queue in the last hour, with a worker that counts jobs:

```text
Window: 2026-12-27T15:20:49.095861+00:00 to 2026-12-27T16:20:49.095861+00:00. 64 attempts in 64 history rows.

Kinds and lanes. Observed times first. What a job reserves stands beside them.
  reply  lane interactive  40 attempts, 0.7 a minute
          running 0.00 s typical, 0.01 s longest
          waiting 0.00 s typical, 0.01 s longest
          CPU of one job: not measured (the job runs on the worker)
          reserved: 0 millicores, 0 MiB
  invoice  lane standard  24 attempts, 0.4 a minute
          running 0.05 s typical, 0.05 s longest
          waiting 0.00 s typical, 0.00 s longest
          CPU of one job: not measured (the job runs on the worker)
          reserved: 0 millicores, 0 MiB

Workers
  jobs-1  running  2 of 2 jobs, 0 left
          peak held: 2 jobs, 0 millicores, 0 MiB
          process CPU 1.7 s, process memory peak 40 MiB
          connections 0 of 5 in use, 0 waiting, 5 left

Queue now: 2 jobs waiting. Oldest wait 7.8 s, lane standard, kind held-invoice.

What limits the queue: Workers are full. held-invoice waits. Raise jobs_at_once, or add a worker.

Suggested size for all workers of this queue together. Assumptions:
  - The size is for all workers of this queue together.
  - Each kind needs attempts a second times its average running time.
  - A few slow runs still take places, so the average is used, not the median.
  - 20% of the places, CPU and memory stay free. Headroom is given once.
  - The result is never smaller than the largest single job.
  - Nothing on any worker is changed.
  - A kind with fewer than 20 attempts is too little seen for a typical time.
  - CPU of an async job is not measured. A CPU size uses what jobs reserve.
  - Child CPU is since each worker started, not only this window.
  - Child memory is the highest a child process had needed so far. A reused child may still hold the peak of an earlier job of another kind. The suggested memory may keep the larger of that peak and what the job reserves.
  Count jobs: jobs_at_once 1
  CPU and memory: CPU not suggested. Memory 40 MiB from observed peaks.
Jobs are waiting, so more arrives than the workers finish. This size is the least.
  Role split: Keep room for interactive: standard waited longer. Give the faster lane a kept share in the lanes setting.
Ask what if: --jobs-at-once N, or --cpu-millicores N --memory-mib N.
Nothing on any worker is changed.
```

The JSON of `--json` carries `limit.reason`, such as `waiting` or `full_jobs`, so a program does not
read the English sentence.

## Repair failed work

```sh
fairlane list --state failed --tenant acme
fairlane list --error-code CARD_EXPIRED --tenant acme
fairlane show JOB_ID --tenant acme
fairlane retry JOB_ID --tenant acme --generation 3 --actor orla --reason "server repaired"
```

`--error-code` finds jobs whose latest error has exactly that [code](jobs.md#error-codes).
`show` prints the history and the `generation`. Passing it back makes sure that you act on what you
saw: if someone was faster, the command is refused. The history records who retried the job and why.
A complete program: [recovery.py](../examples/recovery.py).

Payloads, results and [kept error messages](jobs.md#retries) are private and appear only with
`--content`.

## Resolve uncertain work

An `uncertain` job was interrupted during a step that must not repeat. Fairlane does not know
whether the effect happened.

1. Make sure the worker that ran it is gone. A paused process could still act.
2. Check the other system.
3. Say what you found: `fairlane resolve JOB_ID OUTCOME --tenant acme --generation 2 --actor orla`

| Outcome | Use it when |
| --- | --- |
| `continue` | The effect happened. The job goes on and skips the step |
| `repeat` | It did not happen. The job runs again, with the step |
| `succeeded` | Everything the job had to do is done |
| `failed` | It will not be done |

## Run a delayed job now

`fairlane run-now JOB_ID --tenant acme --actor orla` moves the time of a job to now, whether it was
saved for later or waits for its next attempt. It starts as soon as there is room and does not run
again at the old time. The history records who did it. If the job already waits for a worker, runs or
has ended, nothing changes and the command says so.

## Cancel

`fairlane cancel JOB_ID --tenant acme --actor orla` cancels a waiting job at once. A running one is
asked to stop and becomes `cancelled` when its handler has ended. If it finishes first, its result
stays. A job whose worker is lost ends at once: as `cancelled`, or as `uncertain` if it was in a step
that must not repeat.

To cancel a job only if no worker has started it since you looked, add the `--generation` that `show`
printed. If one has, the command is refused and the job goes on.

## Clean up

Nothing is deleted until you ask for it. Without `--delete` the command only counts.

```sh
fairlane cleanup --all-tenants
fairlane cleanup --all-tenants --delete
```

| Rows | Kept for |
| --- | --- |
| Succeeded jobs and results | 7 days |
| Failed and cancelled jobs | 30 days |
| History | 30 days |
| Idempotency keys | 30 days |
| Events that a broker has | 7 days |
| Refused messages, and events that a broker did not take | 30 days |

Waiting, running and uncertain jobs are never deleted, and neither are events that still wait for a
broker. After a key is deleted, the same request
creates a new job, so keep keys longer than any caller may retry.

## Delete everything of one tenant

Without `--delete` the command only counts.

```sh
fairlane delete-tenant acme
fairlane delete-tenant acme --delete --actor orla
```

It deletes the tenant's jobs in every state, with their results, steps and history, and its
idempotency keys and schedules. This cannot be undone, so the command asks you to type the tenant's
name again. A script gives it with `--confirm acme`.

Stop submitting work for the tenant first. A running job cannot be deleted under its worker. It is
asked to stop, the command says how many jobs are left and ends with exit code 1. Run it again once
they have ended. Do the same if it was interrupted: it goes on with what is left.

In code, `client.preview_tenant_deletion("acme")` counts and
`client.delete_tenant("acme", actor="orla")` deletes. Repeat the call until `left` is 0. The
`fairlane.audit` log of your application then records who deleted which tenant. The command keeps no
such record, because the history goes too.

## Upgrade

Take a [backup](#back-up) first.

`fairlane check` tells whether this release can work with the tables. Workers only need to read and
write rows. [Compatibility and releases](releasing.md#tables) says when old workers may keep running
on newer tables.

When the new tables still work with the release you run:

1. Run `fairlane migrate` with a database user that may change tables. It is safe to run twice.
2. Start the new workers beside the old ones.
3. Stop the old workers.
4. Only now let kinds of jobs `publish` events. An older worker ends such a job without an event.

When they do not, or the changelog says to stop the workers:

1. Stop the workers.
2. Run `fairlane migrate`.
3. Start the new workers.

## Go back to an earlier release

1. Run `fairlane check` with the earlier release.
2. If it succeeds, install that release and restart the workers. The tables stay as they are.
3. If it does not, [restore](#restore) the backup taken before `migrate`, then
   [settle the work that ran after the backup](#after-a-restore). Jobs submitted after the backup
   are lost with it.

## Back up

Take a backup before `migrate`, and on a schedule. Each tool below copies a consistent snapshot
while the database is in use. Do not run `migrate` during the backup.

Redis holds no jobs. Losing it does not lose the queue.

**SQLite.** Copy with the backup command, or with `VACUUM INTO`. `VACUUM INTO` needs a file that
does not exist yet. Do not copy the file while it is open: write-ahead logging keeps recent writes
beside it.

```sh
sqlite3 jobs.db ".backup jobs.backup.db"
sqlite3 jobs.db "VACUUM INTO 'jobs.backup.db'"
```

**PostgreSQL.**

```sh
pg_dump --format=custom --file=fairlane.dump "$PGDATABASE"
```

**MySQL.** Fairlane's tables are InnoDB, so this dump is one consistent snapshot.
The dump has no database name, so it can be loaded under any name.

```sh
mysqldump --single-transaction "$MYSQL_DATABASE" > fairlane.sql
```

**SQL Server.** The path is on the machine that runs SQL Server.

```sql
BACKUP DATABASE [app] TO DISK = N'/var/opt/mssql/backup/fairlane.bak' WITH INIT;
```

## Restore

1. Stop the workers and the bridges, and stop anything else that writes jobs.
2. Restore into an empty database. A restore drops only the tables that are in the backup, so a
   table that a later release added would stay, the schema version would be the old one, and the
   next `fairlane migrate` would stop because that table already exists.
3. Leave the workers stopped. Run `fairlane check`.
4. [Settle the work that ran after the backup](#after-a-restore).
5. Start the workers.
6. [Resolve](#resolve-uncertain-work) every job that is `uncertain`.

**SQLite.** Delete `jobs.db-wal` and `jobs.db-shm` if they are still there, then put the backup in
place of `jobs.db`. That replaces the whole database.

**PostgreSQL.** Create a new database and restore into it, then point Fairlane at that database.

```sh
createdb fairlane_restored
pg_restore --dbname=fairlane_restored fairlane.dump
```

**MySQL.** Create a new database and load the dump, then point Fairlane at that database.

```sh
mysql --execute="CREATE DATABASE fairlane_restored"
mysql fairlane_restored < fairlane.sql
```

**SQL Server.** Close every other connection to that database first. It stays offline until the
restore ends. `WITH REPLACE` replaces the whole database.

```sql
RESTORE DATABASE [app] FROM DISK = N'/var/opt/mssql/backup/fairlane.bak' WITH REPLACE;
```

## After a restore

The restored queue is the queue as it was at the backup. A job that ran after the backup is waiting
or running again. A mail that already went out would go out a second time if a worker started now.

Fairlane does not know what happened after the backup. A job that was waiting then is waiting now,
even if it later sent the mail. A job that was in a step that must not repeat becomes `uncertain`
only after a worker takes it over, and only if that step was already recorded at the backup.

Keep the workers stopped until this is done:

1. List every job that has not finished:
   `fairlane list --all-tenants --limit 500 --state waiting --state running --state retrying --state scheduled --state uncertain`.
   If the list says there is more, pass `--before` with the number it prints.
2. For each job, look at the other systems: mail logs, payment records, and anything else the job
   writes. The restored history stops at the backup.
3. If the work already happened, cancel the job:
   `fairlane cancel JOB_ID --tenant acme --actor orla --reason "already done after the backup"`.
   A waiting job ends as `cancelled`. A running job stays `running` until its lease ends, at most
   `FAIRLANE_LEASE_SECONDS`. Then cancel it: it ends as `cancelled`, or as `uncertain` if it was in
   a step that must not repeat. Then [say what happened](#resolve-uncertain-work).
4. If the work did not happen, leave the job. A worker will run it.
5. If you cannot tell whether a send happened, cancel the job so it cannot run twice. Submit a new
   job later if the other system shows that the send never happened.
6. Jobs submitted after the backup are not in the restored queue. Submit them again from your own
   records.

Then start the workers.

If a bridge connects the queue to a broker, the broker knows more than the
restored queue:

- An event that was sent after the backup is sent again. It has the same id, so a receiver that
  remembers the ids it has seen passes it over.
- A job that you cancel in step 3 tells the broker `cancelled`, although `succeeded` may have gone
  out before. Tell the receivers which end is right.
- A message that arrived after the backup is confirmed at the broker and does not come again by
  itself. Have its sender send it again, or go back in the topic or stream if the broker keeps old
  messages. One that has already become a job finds that job.

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Done |
| 1 | `wait`: the job did not succeed. `delete-tenant --delete`: running jobs are left. Any command: it is done, but its answer could not be written, for example to a full disk |
| 2 | Wrong input or configuration |
| 3 | No such job or schedule for this tenant, or without a tenant when none was given |
| 4 | Refused, because the job changed or is in another state |
| 5 | The database is unavailable or its tables do not match |
| 6 | `wait`: the time ran out |
| 130 | Interrupted with Ctrl-C |

## Traces and metrics

`Metrics` prints Prometheus text. The names below are those names. Tenants are never labels, so a
query looks at a lane, a worker or a reason, not at one tenant.

A lane whose oldest job has waited too long:

```promql
max by (lane) (fairlane_oldest_wait_seconds) > 60
```

Jobs that wait because their tenant is already at its limit:

```promql
sum by (lane) (fairlane_waiting_jobs{reason="tenant_limit"}) > 0
```

Leases that are lost often:

```promql
sum by (kind, lane) (rate(fairlane_attempts_total{outcome="lease_lost"}[5m])) > 0
```

A worker that has stopped reporting:

```promql
fairlane_worker_info offset 10m unless on (worker) fairlane_worker_info
```

A full connection pool:

```promql
fairlane_pool_waiting > 0
or
fairlane_pool_in_use >= fairlane_pool_size
```

`fairlane_events_dropped_total` counts events that a slow observer missed.

## Troubleshooting

**Redis is unreachable.** Submissions go on and workers poll, so jobs start up to one poll interval
later. The log says once that wake-ups are unavailable, and `fairlane_wakeups_degraded` is 1.
Nothing has to be repaired: workers reconnect and then look for work they missed.

**A job stays `running` after its worker died.** It is taken over when the lease ends, at most
`FAIRLANE_LEASE_SECONDS` after the last renewal. If no worker is running, nothing takes it over.

**`WORKER_LOST` "The worker stopped responding", although the worker runs.** Its log then says "This
worker no longer holds the lease" or that a job "changed hands". The worker was cut off from the
database or paused for longer than a lease. Its result was discarded and another attempt runs, if one
is left. If it happens often, look for a [call that blocks](jobs.md#calls-that-block) in a handler.

**"SQLite stayed locked by another writer."** Another process holds a write transaction open. Keep
your own transactions short. Trying again is safe.

**A child process "ended unexpectedly".** It crashed or the system stopped it for using too much
memory. Raise the job's `memory_mib` and the container's limit. When it happens to every calculation
job, look at the lines before it in the log: the child could not import your program.
