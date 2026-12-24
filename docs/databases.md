# Databases and Redis

Jobs, leases, schedules and history live in tables whose names start with `fairlane_`. Create them
with `fairlane migrate`.

Version 0.1 is verified on SQLite, PostgreSQL 17, MySQL 8.4 and SQL Server 2022, with and without
Redis.

| | SQLite | PostgreSQL | MySQL | SQL Server |
| --- | --- | --- | --- | --- |
| Driver | standard library | asyncpg | asyncmy | mssql-python |
| Join your transaction with | `sqlite3.Connection` | asyncpg connection | asyncmy connection | `mssql_python.Connection` |
| Or with a SQLAlchemy session of | no shared driver | `postgresql+asyncpg` | `mysql+asyncmy` | no shared driver |
| Lend your pool as | `fairlane.sqlite.SqlitePool` | asyncpg pool | asyncmy pool | `fairlane.sqlserver.SqlServerPool` |
| Registered operations are | plain functions | async functions | async functions | plain functions |
| Writers at the same time | one | many | many | many |
| Interrupted upgrade | undone | undone | continued by the next `migrate` | undone |

## Connections

A client opens at most `FAIRLANE_POOL_SIZE` connections. One of them is kept for renewing leases.
Workers use their client's pool, so more running jobs do not add connections. A PostgreSQL worker
opens one more, to listen.

For each process: `pool size + 1 for every PostgreSQL worker`. Add up all processes and compare the
sum with what the database allows.

```python
client = Client.connect(url, pool=my_pool)
```

A pool you pass in stays yours and stays open. It needs at least two connections.

## Your own transactions

- **SQLite**: with Python's default mode a transaction starts by itself. With `isolation_level=None`
  run `BEGIN` first. Fairlane uses the connection on your thread.
- **PostgreSQL**: be inside `async with connection.transaction()`.
- **MySQL**: call `await connection.begin()`.
- **SQL Server**: keep `autocommit` off.
- **SQLAlchemy**: nothing. The job joins the transaction of the `AsyncSession` or `AsyncConnection`,
  also when that has sent no statement yet. An engine with the isolation level `AUTOCOMMIT` is refused.

Keep them short. A submission with an ordering key holds a lock until you commit, and other
submissions with that key wait for it. The same goes for the first job a new tenant ever submits. A job that you cancel, retry or resolve
stays locked until you commit, and another change of the same job waits for it. If the database ends
your transaction because of a deadlock, you get `StoreConflictError` and repeat your own work.
Fairlane never repeats it for you.

On MySQL, cancelling, retrying or resolving a job in your transaction also uses one of the client's
own connections for a moment. If the client shares your pool, leave room for it.

## SQLite

One file, on a local disk, for processes on one host. It uses write-ahead logging, so there are two
more files beside it. Do not put it on a network drive.

## MySQL

The default login of MySQL 8 needs an encrypted connection. Add `?encrypt=yes` to the URL. Fairlane
then checks the server's certificate and host name. If a private authority signed the certificate,
name its file as well: `?encrypt=yes&ca_file=/etc/ssl/mysql-ca.pem`.

A fresh container signs its own certificate, which fails that check. For a development server on the
same computer use `?allow_public_key_retrieval=yes`, which logs in without encryption.

## SQL Server

The extra brings Microsoft's ODBC driver, which comes under Microsoft's own license terms. It needs
[OpenSSL on macOS and libltdl and Kerberos libraries on Linux](https://learn.microsoft.com/en-us/sql/connect/python/mssql-python/installation?view=sql-server-ver17).
The URL accepts `encrypt`, `trust_server_certificate` and `authentication`.

Turn on row versions for the database, as Azure SQL does by default. Fairlane never changes the
setting itself:

```sql
ALTER DATABASE app SET READ_COMMITTED_SNAPSHOT ON
```

Fairlane also works without it, with these differences. Looking up a job that another transaction has
not committed yet waits for that commit, and so does starting a later job with the same ordering
key. Listing jobs can meet a worker's write in a deadlock, which
SQL Server may take several seconds to end, so a lost worker's job can be taken over later.

## Redis

```python
client = Client.connect(url, redis_url="redis://localhost")
```

Workers in other processes then start new jobs without waiting for a poll. The command line reads
`FAIRLANE_REDIS_URL`. A message holds no job data, and losing or repeating one does no harm. When
Redis is down, workers [go on polling](operations.md#troubleshooting).

Processes that share a queue need the same `redis_namespace`.

## Secrets and trust

- Keep database URLs in the environment. Error messages never repeat them.
- Payloads and results are stored as readable JSON. Store secrets elsewhere and pass a reference.
- Payloads are decoded into the registered dataclass and never run code. Their content is still
  input from outside: check it in the handler.
- Names are compared exactly, including case and accents, on every database.
