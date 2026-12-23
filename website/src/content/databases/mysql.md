---
order: 2
label: MySQL
title: MySQL job queue for Python asyncio
description: Run background jobs from MySQL 8 tables with asyncmy. Join your own transaction, encrypt the connection and add Redis for faster wake-ups.
answer: Fairlane keeps jobs in tables of your MySQL database and uses asyncmy. Idle workers poll once a second, and optional Redis wake-ups remove that wait.
install: fairlane[mysql]
url: mysql://user:password@host/database?encrypt=yes
wake: Polling, or Redis
---

## Install and connect

```sh
pip install "fairlane[mysql]"
export FAIRLANE_DATABASE_URL="mysql://user:password@host/database?encrypt=yes"
fairlane migrate
```

Fairlane needs MySQL 8.0.17 or newer. Version 0.1.0 is verified on MySQL 8.4.

## Encrypt the connection

The default login of MySQL 8 needs an encrypted connection. With `encrypt=yes` Fairlane checks the server's
certificate and host name. If a private authority signed the certificate, name its file:
`?encrypt=yes&ca_file=/etc/ssl/mysql-ca.pem`.

A fresh container signs its own certificate, which fails that check. For a development server on the same
computer use `?allow_public_key_retrieval=yes`, which logs in without encryption.

## Enqueue in your transaction

```python
await connection.begin()
async with connection.cursor() as cursor:
    await cursor.execute("INSERT INTO orders ...")
await client.enqueue(confirm, Order(1), tenant="acme", connection=connection)
await connection.commit()
client.wake()
```

`connection` is your asyncmy connection. `client.wake()` tells workers to look now instead of at the next poll.

## What to expect

- A job from another process started after a median of 468 ms with a poll every 0.5 seconds, and after 39 ms with
  Redis.
- Under a [mixed load](/docs/performance/#mixed-load) one shared worker started replies after a median of 26 ms without
  Redis. If you give interactive work a worker of its own, use Redis.
- An interrupted `fairlane migrate` is continued by the next one, because MySQL cannot undo a change to its
  tables.

These values were measured on one laptop. [See how](/docs/performance/#what-was-measured).
