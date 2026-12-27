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

There is no broker to run. Redis can speed up wake-ups and is never required. If other systems speak
through RabbitMQ, Kafka, Amazon SQS or NATS, [a bridge connects them](#message-brokers).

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

**Status:** version 0.3 is verified on SQLite, PostgreSQL 17, MySQL 8.4 and SQL Server 2022, with
and without Redis. The [database guide](https://fairlane.orwamahmoud.com/docs/databases/) says what differs between them.

## Message brokers

Your application puts jobs into its database without a broker. When other systems use one, a bridge
turns their messages into jobs and tells them how the jobs ended:

```python
import os

from fairlane import Bridge, Intake, Route
from fairlane.brokers import RabbitExchange, RabbitMQ, RabbitQueue

server = RabbitMQ(url=os.environ["RABBITMQ_URL"])
bridge = Bridge(
    source="billing",
    intakes=[
        Intake(
            name="orders",
            queue=RabbitQueue(server=server, name="orders"),
            routes=[Route(source="shop", event="order.paid", job=greet, tenants=["acme"])],
        )
    ],
    publish_to=RabbitExchange(server=server, name="jobs"),
)
```

```sh
fairlane bridge app:bridge
```

A message that arrives twice makes one job. An event is stored together with the end of its job and sent
until the broker has it. Install `fairlane[rabbitmq]`, `fairlane[kafka]`, `fairlane[sqs]` or
`fairlane[nats]`, and read [the guide](https://fairlane.orwamahmoud.com/docs/brokers/).

## Operating a queue

- `fairlane capacity` reads what your jobs did in the last hour and suggests
  [how many should run at once](https://fairlane.orwamahmoud.com/features/worker-size/).
- `fairlane[opentelemetry]` puts each attempt into
  [the trace of the request](https://fairlane.orwamahmoud.com/features/opentelemetry/) that started it.
  [Prometheus metrics](https://fairlane.orwamahmoud.com/features/metrics/) need no package.
- [The operations guide](https://fairlane.orwamahmoud.com/docs/operations/) covers failed work, upgrades,
  backups and restores.

## Learn more

- [Writing jobs](https://fairlane.orwamahmoud.com/docs/jobs/): transactions, retries, steps that must not repeat, CPU work,
  recurring jobs.
- [Running workers](https://fairlane.orwamahmoud.com/docs/workers/): how many jobs run at once, lanes, tenants, shutdown, metrics.
- [Operating a queue](https://fairlane.orwamahmoud.com/docs/operations/): finding and repairing failed work, cleanup, upgrades,
  backups, troubleshooting.
- [Message brokers](https://fairlane.orwamahmoud.com/docs/brokers/): routes, repeated and refused messages, events.
- [Databases and Redis](https://fairlane.orwamahmoud.com/docs/databases/): connections, pools, caller-owned transactions, limits.
- [Performance](https://fairlane.orwamahmoud.com/docs/performance/): how to measure, and what was measured.
- [Compatibility and releases](https://fairlane.orwamahmoud.com/docs/compatibility/): what a version promises, and going back.
- [Examples](https://fairlane.orwamahmoud.com/docs/examples/): complete programs.

To work on Fairlane itself, read [AGENTS.md](https://github.com/orwa-mahmoud/fairlane/blob/main/AGENTS.md) and run
`uv run --locked --all-extras python checks.py`.

## License

Fairlane is released under the [Apache License 2.0](https://github.com/orwa-mahmoud/fairlane/blob/main/LICENSE).
