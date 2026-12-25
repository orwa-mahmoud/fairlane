# Databases and Redis

Jobs, leases, schedules and history live in tables whose names start with `fairlane_`. Create them
with `fairlane migrate`.

A migration tool that compares the database with your own models does not know these tables and may
propose to drop them. Leave names that start with `fairlane_` out of its comparison.

Version 0.2 is verified on SQLite, PostgreSQL 17, MySQL 8.4 and SQL Server 2022, with and without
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

Workers renew the leases of their running jobs through that pool. If your handlers take all its
connections and keep them for longer than `FAIRLANE_LEASE_SECONDS`, the renewals come too late and
the jobs start again, although their worker still lives. Give a worker a pool that its handlers do
not use, or let Fairlane open its own.

## Your own transactions

- **SQLite**: with Python's default mode a transaction starts by itself. With `isolation_level=None`
  run `BEGIN` first. Fairlane uses the connection on your thread.
- **PostgreSQL**: be inside `async with connection.transaction()`.
- **MySQL**: call `await connection.begin()`.
- **SQL Server**: keep `autocommit` off.
- **SQLAlchemy**: nothing. The job joins the transaction of the `AsyncSession` or `AsyncConnection`,
  also when that has sent no statement yet. An engine with the isolation level `AUTOCOMMIT` is refused.

Keep them short. A submission with an ordering key holds a lock until you commit, and other
submissions with that key wait for it. The same goes for the first job a new tenant ever submits. A job that you cancel, run now, retry or resolve
stays locked until you commit, and another change of the same job waits for it. If the database ends
your transaction because of a deadlock, you get `StoreConflictError` and repeat your own work.
Fairlane never repeats it for you.

On MySQL, changing a job in your transaction also uses one of the client's
own connections for a moment. If the client shares your pool, leave room for it.

## Let PostgreSQL keep tenants apart

Every call of the client names its tenant, and your own SQL on the `fairlane_` tables has to do the
same. PostgreSQL can check it: a guarded database user sees and changes only the rows of the tenant
that its transaction names. This is off by default, and other databases refuse it.

Create the user yourself, and give it its rights after the first `migrate`:

```sql
CREATE ROLE app LOGIN PASSWORD '...';
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO app;
```

Then turn on the guard, with the user that owns the tables. `app.tenant` is a setting whose name you
choose:

```sh
fairlane migrate --guard-user app --guard-setting app.tenant
```

In code it is `client.migrate(guard=TenantGuard(user="app", setting="app.tenant"))`. The guard stays
in force, and every later `migrate` adds it to new tables without the option. Several users can be
guarded, each with a call of its own. Restart the application afterwards, because a client looks up
only once whether its user is guarded.

The guarded user must not own the tables, be a superuser or have `BYPASSRLS`, because PostgreSQL does
not guard those. `migrate` refuses such a user.

**In your own transactions, name the tenant each time.** It then ends with the transaction:

```python
async with connection.transaction():
    await connection.execute("SELECT set_config('app.tenant', $1, true)", "acme")
    await client.enqueue(confirm, Order(1), tenant="acme", connection=connection)
```

A job for another tenant is refused. Calls without `connection` need nothing: the client names the
tenant that you give it.

**What a transaction without a tenant sees** is your choice:

| | Nothing (default) | Every tenant, with `--unset-means-all` |
| --- | --- | --- |
| A forgotten tenant | shows no rows | shows the rows of all tenants |
| Workers | need another user | can use the same user |
| `tenant=ALL`, jobs without a tenant, `client.changes()` | need another user | work |

By default, run the workers and the admin page as a second user with the same rights and no guard. A
worker with the guarded user stops at its start and says so.

To end the guard, drop the policies whose names start with `fairlane_guard_` on every table.

## PgBouncer in front of PostgreSQL

PgBouncer refuses Fairlane's connections until its configuration has this line:

```ini
ignore_startup_parameters = lock_timeout
```

It then drops the limit that Fairlane sets for waiting on a lock, `FAIRLANE_DATABASE_WAIT_SECONDS`.
Give it to the database user instead, 10 seconds by default: `ALTER ROLE app SET lock_timeout = '10s'`.

With `pool_mode = transaction`, two more things apply:

- PgBouncer has to be version 1.21 or later, with `max_prepared_statements` above 0.
- PostgreSQL's notifications [do not pass](https://www.pgbouncer.org/features.html), so workers find
  jobs of other processes when they poll. Connect the workers to PostgreSQL directly or add
  [Redis](#redis) to start them at once.

## SQLite

One file, on a local disk, for processes on one host. It uses write-ahead logging, so there are two
more files beside it. Do not put it on a network drive.

In a transaction of your own, submit the job before your own writes. `enqueue` waits for another
writer without stopping the event loop, and after it your transaction is the only writer. `sqlite3`
itself stops the loop while it waits. A worker or a client of the same process that is writing then
cannot finish, and you get `database is locked` after 5 seconds.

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

On macOS, version 1.19 of the driver can end the whole process when several threads send texts of more
than 4,000 characters at the same time. Run a worker with such payloads or results in a Linux
container.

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

A Redis user with limited rights needs `PUBLISH`, `SUBSCRIBE` and `PING`, and the channel
`fairlane:default:work`, where `default` is the namespace.

## Secrets and trust

- Keep database URLs in the environment. Error messages never repeat them.
- Payloads and results are stored as readable JSON. Store secrets elsewhere and pass a reference.
- Payloads are decoded into the registered dataclass and never run code. Their content is still
  input from outside: check it in the handler.
- Names are compared exactly, including case and accents, on every database.
