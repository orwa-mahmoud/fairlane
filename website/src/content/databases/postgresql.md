---
order: 1
label: PostgreSQL
title: PostgreSQL job queue for Python asyncio
description: Run background jobs from PostgreSQL tables with asyncpg. Workers wake on commit, jobs join your transaction and no broker is needed.
answer: Fairlane keeps jobs in tables of your PostgreSQL database and uses asyncpg. Workers listen for a notification, so a job starts when your transaction commits.
install: fairlane[postgres]
url: postgres://user:password@host/database
wake: Notification on commit
---

## Install and connect

```sh
pip install "fairlane[postgres]"
export FAIRLANE_DATABASE_URL=postgres://user:password@host/database
fairlane migrate
```

Version 0.1.0 is verified on PostgreSQL 17. The tables have names that start with `fairlane_`.

## Enqueue in your transaction

```python
async with connection.transaction():
    await connection.execute("INSERT INTO orders ...")
    await client.enqueue(confirm, Order(1), tenant="acme", connection=connection)
```

`connection` is your asyncpg connection. The commit itself wakes the workers, so there is nothing to call
afterwards.

## Share your pool

```python
client = Client.connect(url, pool=my_pool)
```

An asyncpg pool that you pass in stays yours and stays open. It needs at least two connections. Without one, a
client opens at most `FAIRLANE_POOL_SIZE` connections, five by default. Each worker opens one more, to listen.

## What to expect

- A job from another process started after a median of 16 ms, because no poll is involved. Redis adds nothing
  here.
- With 100,000 waiting jobs, a scheduling round took 3 ms for one tenant and 24 ms for 1,000 tenants.
- When replies matter, give interactive work a worker of its own. In the
  [mixed load](/docs/performance/#mixed-load) that made them faster than one shared worker did.

These values were measured on one laptop. [See how](/docs/performance/#what-was-measured).
