---
order: 3
label: SQL Server
title: SQL Server job queue for Python asyncio
description: Run background jobs from Microsoft SQL Server tables with mssql-python. Join your own transaction, use row versions and wake workers with Redis.
answer: Fairlane keeps jobs in tables of your SQL Server database and uses Microsoft's mssql-python driver. Idle workers poll once a second, or wake at once with optional Redis.
install: fairlane[sqlserver]
url: sqlserver://user:password@host/database
wake: Polling, or Redis
---

## Install and connect

```sh
pip install "fairlane[sqlserver]"
export FAIRLANE_DATABASE_URL=sqlserver://user:password@host/database
fairlane migrate
```

Fairlane needs SQL Server 2019 or newer. Version 0.1.0 is verified on SQL Server 2022. The extra brings
Microsoft's ODBC driver, which comes under Microsoft's own license terms and needs
[OpenSSL on macOS and libltdl and Kerberos libraries on Linux](https://learn.microsoft.com/en-us/sql/connect/python/mssql-python/installation?view=sql-server-ver17).

The URL accepts `encrypt`, `trust_server_certificate` and `authentication`.

## Turn on row versions

```sql
ALTER DATABASE app SET READ_COMMITTED_SNAPSHOT ON
```

Azure SQL does this by default. Fairlane never changes the setting itself and also works without it. Then looking
up a job that another transaction has not committed waits for that commit, and a listing can meet a worker's
write in a deadlock.

## Enqueue in your transaction

```python
connection.cursor().execute("INSERT INTO orders ...")
await client.enqueue(confirm, Order(1), tenant="acme", connection=connection)
connection.commit()
client.wake()
```

`connection` is an `mssql_python.Connection` with `autocommit` off. Registered operations are plain functions on
this database.

## What to expect

- A job from another process started after a median of 459 ms with a poll every 0.5 seconds, and after 80 ms with
  Redis.
- The server ran under processor emulation for these measurements, so expect it to be faster on a real one.
- Give interactive work a worker of its own and use Redis when replies matter.

[See how this was measured](/docs/performance/#what-was-measured).
