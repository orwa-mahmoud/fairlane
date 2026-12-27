# Writing jobs

## Register a job

A job has a kind, a dataclass payload and a handler. Payloads and results may hold text, numbers,
booleans, dates, UUIDs, decimals, enums, lists, dictionaries and other dataclasses.

```python
@jobs.job("send-invoice", Invoice, max_attempts=5, timeout_seconds=30)
async def send_invoice(context: JobContext, invoice: Invoice) -> str: ...
```

When a payload changes shape, register the new one with `version=2` beside the old one. Queued jobs
of version 1 keep running, and a worker never takes a version it has no handler for. A new field with
a default value needs no new version, but deploy the workers before the callers: a worker with the old
class fails a job that has the field.

### Submit without the handler

A web app can submit jobs without loading the code that runs them. Describe the job in a module that
both sides import:

```python
# contracts.py
jobs = JobRegistry()
send_invoice = jobs.describe("send-invoice", Invoice, lane="mails", max_attempts=5)
```

The web app calls `client.enqueue(send_invoice, Invoice(number=7))`. The worker adds the handler:

```python
# handlers.py, run with: fairlane worker handlers:jobs
from contracts import Invoice, jobs, send_invoice


@jobs.handles(send_invoice)
async def run_send_invoice(context: JobContext, invoice: Invoice) -> str: ...
```

`describe` takes the same options as `job`, so the lane, priority, CPU and memory are written once.
A worker leaves the jobs of a kind without a handler to other workers, and names these kinds in its
log when it starts. If no worker has the handler, the jobs wait and `fairlane explain` says so.

## Submit a job

```python
await client.enqueue(
    send_invoice,
    Invoice(number=7),
    tenant="acme",
    owner="user-17",
    idempotency_key="invoice-7",
    ordering_key="customer-42",
    due_at=tomorrow,
)
```

- **`tenant`** names who the job belongs to: a company or workspace with one user or many, or a
  single user. Leave it out for a job of the system itself, or in an app without tenants. The
  handler then sees `None`. Jobs without a tenant count as one group, for
  [limits and turns](workers.md#who-goes-next) too. Reads and changes of a job need its tenant, and without one they only reach jobs that
  have none. Tenants separate data by name only: code that can reach the database can reach every
  tenant.
  `client.jobs(tenant=ALL)` lists the jobs of every tenant and those without one, and
  `client.counts(tenant=ALL)` counts them by state. Only the name `ALL` does this, so a tenant that
  was forgotten never shows the jobs of others.
  Both take `since` and `until` for the jobs submitted in that time. `client.page(2, sort=JobSort.KIND)`
  returns one page of a list in the order you choose, with the number of jobs in it.
- **`owner`** is optional and names the user the job was started for, with or without a tenant.
  `client.jobs(tenant="acme", owner="user-17")` lists that user's jobs. The handler has it as
  `context.owner`, and a schedule passes it to each of its jobs. It does not change which job
  starts next. Use your own id of the user, not a name or an email address.
- **`idempotency_key`** makes the request repeatable. The same tenant, kind and key return the
  original job, and so do the same kind and key without a tenant. A different payload or
  owner raises `IdempotencyConflictError`, which names that job. Use a new key for new work.
  `client.find("send-invoice", idempotency_key="invoice-7", tenant="acme")` returns the job of a key,
  or `None` when the key was never used or was cleaned up. The handler has the key as
  `context.idempotency_key`, also in a compute job.
- **`wait_for_key=False`** does not wait while another open transaction is saving the same key. See
  [a key that is being saved](#a-key-that-is-being-saved).
- **`ordering_key`** runs the tenant's jobs with that key one at a time, in order. A retry keeps its
  place. A failed or cancelled job lets the next one go, and an uncertain one blocks until it is
  resolved. A job for later joins the order when it becomes due.
- **`due_at`** needs a time zone. `client.run_now(job_id, tenant="acme", actor="orla")` runs the job
  before that time, and `context.scheduled_for` still holds the time you asked for. `changed` in the
  answer is false if the job had already started or ended.
- **`correlation_id`** appears in events and audit records.

## Submit inside your own transaction

Pass your connection. Fairlane writes through it and never commits it.

```python
async with connection.transaction():
    await connection.execute("INSERT INTO orders ...")
    await client.enqueue(confirm, Order(1), tenant="acme", connection=connection)
client.wake()
```

With SQLAlchemy, pass the `AsyncSession` or the `AsyncConnection` itself:

```python
async with session.begin():
    session.add(order)
    await client.enqueue(confirm, Order(1), tenant="acme", connection=session)
client.wake()
```

Its engine has to use `postgresql+asyncpg` or `mysql+asyncmy`.

`client.wake()` after the commit starts the job at once. Without it, the next poll finds the job.
On PostgreSQL the job starts at once without the call. A complete program:
[transaction.py](../examples/transaction.py).

### A key that is being saved

Another transaction may have saved the same idempotency key without committing yet. Your call then
waits for it to end. To go on at once instead:

```python
from fairlane.errors import IdempotencyKeyBusyError

try:
    await client.enqueue(
        confirm, Order(1), idempotency_key="order-1", connection=connection, wait_for_key=False
    )
except IdempotencyKeyBusyError:
    ...  # Nothing was saved. Try again later.
```

Your transaction stays usable. When you try again, you get the first job if the other transaction
committed, and a new one if it rolled back.

- The option is about the idempotency key only. Jobs with the same `ordering_key` still wait for
  each other's commit.
- **MySQL** uses another connection of the client's pool for a moment to look at the key. When none is
  free, or when both submissions arrive in the same instant, the error comes after about a second,
  the shortest wait that MySQL has. With `innodb_rollback_on_timeout` on, that wait also ends your
  transaction.
- **SQLite** has one writer at a time and does not say what it writes. The error therefore comes
  whenever another connection keeps writing, whatever its key. If your transaction has read data that
  has changed since, SQLite no longer lets it write: you get `StoreBusyError` and start it again.

### Change a job in your own transaction

`cancel`, `run_now`, `retry`, `resolve` and `run_schedule` take your connection too. An order and
its waiting job then go together:

```python
async with connection.transaction():
    await connection.execute("DELETE FROM orders ...")
    await client.cancel(job_id, tenant="acme", actor="orla", connection=connection)
client.wake()
```

No worker starts the job while your transaction is open. If you roll back, nothing has happened to
it. Call `client.wake()` after the commit on every database: the `fairlane.audit` log then records
the cancel, run now, retry or resolve, once the database confirms the commit.

A running job is not cancelled this way, because your open transaction would keep its worker from
renewing its jobs. `cancel` raises `JobRunningError`. Commit first, then cancel without
`connection`.

## Cancel only what you saw

`cancel` also asks a running job to stop. To leave a job alone that a worker has started since you
read it, pass the `generation` you read. `cancel` then raises `StaleJobError` and the job goes on:

```python
job = await client.get(job_id, tenant="acme")
...
await client.cancel(job.id, tenant="acme", generation=job.generation, actor="orla")
```

## Use the database in a handler

A handler never holds a connection, so waiting for another service cannot exhaust the pool.
Register each piece of database work, and it runs in a short transaction of its own:

```python
@jobs.reads("load-order")
async def load_order(connection, number: int) -> dict[str, str]: ...


order = await context.read(load_order, 7)
```

Operations return plain data. With SQLite and SQL Server they are plain functions, and with
PostgreSQL and MySQL they are async functions.

## Retries

An exception leads to another attempt after a growing, capped delay. Change that with
`retry=RetryPolicy(...)`. To decide in the handler:

```python
from fairlane.errors import JobFailedError

raise JobFailedError("no such customer", retry=False)
raise JobFailedError("rate limited", retry_after_seconds=60)
```

A wait that is not a number, or is longer than 100 years, is written to the worker's log, and the
retry policy decides.

The error keeps this meaning when a task of an `asyncio.TaskGroup` raises it.

The text of a `JobFailedError` is stored for operators. Other exceptions are stored by type only,
because their text may be private. The worker's log has the full error.

To store that text too, start workers with `FAIRLANE_KEEP_ERROR_MESSAGES=true`. Fairlane then keeps
the first 1,000 characters of the message for each failed attempt. They are shown like payloads and
results: in `fairlane show JOB_ID --content`, and on the admin page to those who may `view_data`. In
your own code, read `message` in `client.history()`.

### Error codes

Give an error a code to find such jobs later, whatever the text says:

```python
raise JobFailedError("the card ended in March", code="CARD_EXPIRED", retry=False)
```

The job keeps the code of its latest error in `job.outcome.error_code`, apart from the text. Without a
code of your own it is the name of the error's class, such as `ValueError`. A code has up to 200
characters. One that cannot be stored is written to the worker's log, and the name of the class takes
its place.

Fairlane has codes of its own, in `fairlane.ErrorCode`:

| Code | Meaning |
| --- | --- |
| `TIMED_OUT` | The attempt reached its time limit |
| `WORKER_LOST` | The worker stopped responding |
| `PROCESS_LOST` | The process of a calculation job ended without an answer |
| `UNKNOWN_OUTCOME` | The job is `uncertain`, whatever interrupted it |

[Find jobs by their code](operations.md#repair-failed-work) with `client.jobs(error_code="CARD_EXPIRED")`,
the commands or the admin page. Only jobs with exactly that code are found. Jobs that failed before
release 0.2.0 have none.

## Show how far a job is

```python
@jobs.job("read-document", Document)
async def read_document(context: JobContext, document: Document) -> None:
    for number, page in enumerate(document.pages, start=1):
        await read_page(page)
        context.progress(100 * number / len(document.pages), f"Reading page {number}")
```

- Give a percent from 0 to 100, a text of at most 200 characters, or both. Give only the text when
  the size of the work is not known.
- `client.get(...)`, `client.jobs(...)` and `fairlane show` have the newest value as `progress`.
- Call it as often as you like, also from a thread and in a compute job. The worker saves the
  progress of all its running jobs in one write, at most once a second, and the last value with the
  outcome of the job.
- A new attempt starts without progress. Progress that cannot be saved never fails the job.
- Everyone who may see the job can read the text. Keep private data out of it.

A complete program: [progress.py](../examples/progress.py).

## Work that must not happen twice

**A handler can run more than once.** A worker may die after acting and before recording it. There
are three ways to deal with that.

If the action is a change in the database that keeps the jobs, make the change and end the job in
one transaction:

```python
@jobs.writes("mark-paid")
async def mark_paid(connection: asyncpg.Connection, invoice: int) -> None:
    await connection.execute("UPDATE invoices SET paid = true WHERE id = $1", invoice)


@jobs.job("pay", Invoice)
async def pay(context: JobContext, invoice: Invoice) -> None:
    await context.finish(mark_paid, invoice.id)
```

Either both are stored or neither is, so the change is made once. What the function returns becomes
the result of the job. Call `finish` last: what the handler returns or raises after it changes
nothing. As with every registered function, it is a plain function on SQLite and SQL Server.

If the other side accepts an idempotency key, send one that stays the same in every attempt:

```python
await payments.charge(amount, idempotency_key=context.operation_key("charge"))
```

If it does not, make the action a step that must not repeat:

```python
await context.step("send", lambda: mail.send(message), repeatable=False)
```

The step is recorded before it acts. If anything interrupts it, the job becomes `uncertain` and is
not run again until [someone resolves it](operations.md#resolve-uncertain-work). When you know that
nothing happened, for example because the connection was refused, raise `EffectNotAppliedError` and
the job is retried as usual.

A step without `repeatable=False` is a checkpoint: later attempts reuse its result.

- **Give each step of a job its own name.** Using the same name twice in one attempt raises an error.
  In a loop, put the number in the name, as in `f"mail-{number}"`. A later attempt still returns the
  stored result of a step that an earlier attempt finished.
- **Return plain data or nothing** from a step: text, numbers, booleans, lists and dictionaries with text
  keys. The response object of a mail library cannot be stored, so the job would become `uncertain`
  although the mail was sent.

Fairlane cannot detect or undo effects in other systems. It can only refuse to repeat one blindly.

## Calls that block

All async handlers of a worker share one event loop. A call that waits without `await`, such as
`requests.get(...)` or `time.sleep(...)`, stops every other job of the worker. When it lasts longer
than `FAIRLANE_LEASE_SECONDS`, the worker cannot say that it is alive, and its jobs count as lost. Use
an async library, or run the call in a thread:

```python
answer = await asyncio.to_thread(requests.get, url, timeout=30)
```

## CPU work

A long computation in an async handler holds up all the others, and in a thread it still slows them
down. Give it the compute profile and it runs in a child process:

```python
@jobs.job("render", Report, profile=Profile.COMPUTE, lane=Lane.HEAVY)
def render(context: ComputeContext, report: Report) -> int: ...
```

Define compute jobs at the top level of a module that can be imported. Every child imports your program
first, so start the program below `if __name__ == "__main__":`. Without that line each child would run
all of it again. The child gets the job's
identity and payload, and asks its worker to run registered operations. These take and return plain
values, lists, tuples, sets and dictionaries. Pass the fields of a dataclass and the value of an enum.
Each call may carry about as much as a payload, which is 64 KiB unless `FAIRLANE_MAX_PAYLOAD_BYTES` says
otherwise. Read more than that in several calls. A handler may call them from several threads, and has
to wait for its threads before it returns.

`timeout_seconds` counts from the moment the handler begins. The start of the child process, which
imports your application, is not part of it.

[FAIRLANE_COMPUTE_MAX](workers.md#calculation-jobs) sets how many of these jobs run at once. On a worker
with CPU and memory, [say what the job needs](workers.md#cpu-and-memory):
`cpu_millicores=1000, memory_mib=512`.

In an async handler, `async with context.waiting():` lends the job's CPU to others during a long
wait. Its memory stays reserved. On a worker that counts jobs it changes nothing.

## Recurring jobs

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

The rule has five fields: minute, hour, day of month, month and day of week. Call `schedule` on
every start of your application if you like: an unchanged rule keeps its next run.

Zones other than `UTC` need time zone data. On Windows it is installed with Fairlane. Other systems
have their own, but small container images often leave it out. Install the `tzdata` package there,
from PyPI or your system's.

- **When clocks change**, a fixed time still runs once: at the change if the clocks skip it, and the
  first time if it comes twice. A rule with `*` as its hour follows elapsed time.
- **After downtime** a schedule runs once for everything it missed. `missed=Missed.SKIP` runs
  nothing, and `Missed.ALL` runs each, up to the 100 most recent.

`fairlane schedules preview "30 8 * * MON-FRI" Europe/London` shows coming runs.

An operator can change a schedule while the application stays as it is:

- `client.change_schedule` gives it other times. They stay in force when the application calls
  `schedule` again, until `client.restore_schedule`.
- `client.add_schedule` runs the same job at more times, as a schedule of its own. It gets the same
  input, and also a new one that the application saves later.
- `client.run_schedule` runs the job once, now, and records who did.

`fairlane schedules change`, `restore`, `add` and `run` do the same, and so does the
[admin page](operations.md#use-the-admin-page).
