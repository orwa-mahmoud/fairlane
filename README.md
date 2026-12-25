# Fairlane

Background jobs for asyncio that are fair to every tenant, kept in your own SQL database.

![Company A sends 1,500 jobs. Jobs of companies B and C still get their turn: a quick reply starts after 3 to 11 ms, company B's export after 117 ms and company C's long report after 4 ms.](https://raw.githubusercontent.com/orwa-mahmoud/fairlane/main/.github/images/fair-turns.gif)

*One worker with its CPU and memory set, and room kept for replies and for long reports.*

- **Submit a job inside your own transaction.** It exists when you commit and never if you roll
  back. A [SQLAlchemy session](https://fairlane.orwamahmoud.com/guides/sqlalchemy-transaction/)
  works too. Repeating a request returns the same job.
- **Say what runs, in one line.** `FAIRLANE_LANES=replies:10-60,emails,reports:0-20` keeps 10 places
  free for replies and runs at most 20 reports.
  [Your own lanes](https://fairlane.orwamahmoud.com/features/priority-lanes/).
- **One tenant cannot block the rest.** Give each a
  [limit by its plan](https://fairlane.orwamahmoud.com/features/tenant-limits/): free runs 2, pro
  runs 20. With CPU and memory set, tenants also take turns.
  [PostgreSQL itself](https://fairlane.orwamahmoud.com/docs/databases/#let-postgresql-keep-tenants-apart)
  can keep their rows apart.
- **Start with one number, or none.** 50 jobs run at once until you change it, and a worker can
  [take the size of its server](https://fairlane.orwamahmoud.com/features/resource-budgets/).
  [Your own function](https://fairlane.orwamahmoud.com/features/choosing-the-next-job/#your-own-rule)
  can choose the next job.
- **Failures are visible and safe to repair.** A lost worker's jobs are taken over. A message whose
  delivery is unknown waits for a person instead of being sent twice.

There is no broker to run. Redis can speed up wake-ups and is never required.

[Documentation](https://fairlane.orwamahmoud.com/docs/) · [Guides](https://fairlane.orwamahmoud.com/guides/) · [Reference](https://fairlane.orwamahmoud.com/docs/reference/) · [Questions](https://fairlane.orwamahmoud.com/faq/)

## Quickstart

Fairlane needs Python 3.12 or newer. SQLite needs nothing else.

```sh
pip install fairlane
export FAIRLANE_DATABASE_URL=sqlite:///jobs.sqlite3
```

Save this as `app.py`:

```python
import asyncio
import os
from dataclasses import dataclass

from fairlane import Client, JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Greeting:
    name: str


@jobs.job("greet", Greeting)
async def greet(context: JobContext, payload: Greeting) -> str:
    return f"Hello, {payload.name}!"


async def main() -> None:
    async with Client.connect(os.environ["FAIRLANE_DATABASE_URL"]) as client:
        await client.migrate()
        job = await client.enqueue(
            greet, Greeting("Ada"), tenant="acme", idempotency_key="greet-ada"
        )
        print(job.job_id)


if __name__ == "__main__":
    asyncio.run(main())
```

Submit the job. Running it again prints the same id, because the idempotency key is the same.

```sh
python app.py
```

Run a worker. Stop it with Ctrl-C: it finishes what is running first.

```sh
fairlane worker app:jobs
```

In another terminal with the same variable, or after the worker has stopped, read the result from the
database:

```sh
fairlane show JOB_ID --tenant acme --content
```

## Databases

| Database | Install | URL | Workers wake by |
| --- | --- | --- | --- |
| SQLite | `fairlane` | `sqlite:///jobs.sqlite3` | polling, at once in the same process |
| PostgreSQL | `fairlane[postgres]` | `postgres://user:password@host/database` | notification on commit |
| MySQL 8.0.17 or newer | `fairlane[mysql]` | `mysql://user:password@host/database?encrypt=yes` | polling |
| SQL Server 2019 or newer | `fairlane[sqlserver]` | `sqlserver://user:password@host/database` | polling |

`fairlane[redis]` adds wake-ups through Redis to any of them.

**Status:** version 0.2 is verified on SQLite, PostgreSQL 17, MySQL 8.4 and SQL Server 2022, with
and without Redis. The [database guide](https://fairlane.orwamahmoud.com/docs/databases/) says what differs between them.

## Learn more

- [Writing jobs](https://fairlane.orwamahmoud.com/docs/jobs/): transactions, retries, steps that must not repeat, CPU work,
  recurring jobs.
- [Running workers](https://fairlane.orwamahmoud.com/docs/workers/): how many jobs run at once, lanes, tenants, shutdown, metrics.
- [Operating a queue](https://fairlane.orwamahmoud.com/docs/operations/): finding and repairing failed work, cleanup, upgrades,
  troubleshooting.
- [Databases and Redis](https://fairlane.orwamahmoud.com/docs/databases/): connections, pools, caller-owned transactions, limits.
- [Performance](https://fairlane.orwamahmoud.com/docs/performance/): how to measure, and what was measured.
- [Compatibility and releases](https://fairlane.orwamahmoud.com/docs/compatibility/): what a version promises, and going back.
- [Examples](https://fairlane.orwamahmoud.com/docs/examples/): complete programs.

To work on Fairlane itself, read [AGENTS.md](https://github.com/orwa-mahmoud/fairlane/blob/main/AGENTS.md) and run
`uv run --locked python checks.py`.

## License

Fairlane is released under the [Apache License 2.0](https://github.com/orwa-mahmoud/fairlane/blob/main/LICENSE).
