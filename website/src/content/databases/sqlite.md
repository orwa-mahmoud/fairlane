---
order: 4
label: SQLite
title: SQLite job queue for Python asyncio
description: Run background jobs from one SQLite file with nothing to install but the library. Good for one host, with transactions and recovery included.
answer: Fairlane keeps jobs in one SQLite file and uses the driver in Python's standard library. Every process on the same host can submit and run jobs.
install: fairlane
url: sqlite:///jobs.sqlite3
wake: Polling, at once in the same process
---

## Install and connect

```sh
pip install fairlane
export FAIRLANE_DATABASE_URL=sqlite:///jobs.sqlite3
fairlane migrate
```

`sqlite:///jobs.sqlite3` is a file in the working directory. Write four slashes for an absolute path:
`sqlite:////var/lib/app/jobs.sqlite3`.

## One file, one host

The file has to be on a local disk. Do not put it on a network drive. Fairlane uses write-ahead logging, so there
are two more files beside it.

SQLite lets one process write at a time. Keep your own write transactions short, because everyone else waits for
them.

## Enqueue in your transaction

```python
connection = sqlite3.connect("jobs.sqlite3")
await client.enqueue(confirm, Order(1), tenant="acme", connection=connection)
connection.execute("INSERT INTO orders ...")
connection.commit()
client.wake()
```

Submit the job before your own writes. `enqueue` lets the event loop go on while another connection writes, and
the transaction is the only writer from then on. A write of your own stops the loop while it waits. If a worker or
a client in the same process is writing, it cannot finish either, and you get `database is locked` after 5 seconds.

In Python's default mode the transaction starts by itself. With `isolation_level=None` run `BEGIN` first.

## What to expect

- A job started after a median of 4 ms when it was submitted in the worker's own process.
- Run one shared worker process. One worker per lane made replies slower, because processes take turns on the
  single write lock.
- With 16 slots, a backlog of short jobs finished at 533 jobs a second.

These values were measured on one laptop. [See how](/docs/performance/#what-was-measured).
