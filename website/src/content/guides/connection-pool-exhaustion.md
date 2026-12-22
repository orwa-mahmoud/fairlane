---
order: 3
topic: resources
label: "Protect the pool"
title: "Background jobs and database pool exhaustion"
description: "Workers that hold a connection while they wait for an API empty the pool for everyone. How Fairlane avoids it and how to count connections before you scale."
answer: "Never hold a connection during slow work. A Fairlane handler does not get one. Each piece of database work borrows a connection for a short transaction and gives it back."
---

## How a pool runs dry

A job loads a row, calls a slow service for eight seconds and writes the answer, all with one connection. Twenty such jobs hold twenty connections and
do nothing with them. The next request waits, times out and looks like a database problem.

## Read, let go, work, write

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Summary:
    order: int


@jobs.reads("load-order")
def load_order(connection, number: int) -> dict[str, str]:
    return {"note": "Leave it at the door"}


@jobs.job("summarise", Summary)
async def summarise(context: JobContext, summary: Summary) -> str:
    order = await context.read(load_order, summary.order)
    async with context.waiting():
        return await service.ask(order["note"])
```

`service` stands for whatever is slow in your case. `context.read` runs the function in a short transaction of its own. While the service thinks, the job holds no connection. On PostgreSQL and MySQL
write the operation with `async def`.

## Count before you scale

A client opens at most `FAIRLANE_POOL_SIZE` connections, five by default, however many jobs run. A PostgreSQL worker opens one more to listen.

| Processes | Connections at most |
| --- | --- |
| 3 web servers with a client each | 15 |
| 4 PostgreSQL workers | 24 |
| Together, before your application's own pools | 39 |

Compare the sum with what the database allows. PostgreSQL usually allows 100 unless you change
[`max_connections`](https://www.postgresql.org/docs/current/runtime-config-connection.html).

## Watch it

`fairlane_pool_waiting` counts requests that wait for a connection. If it stays above zero, make the pool larger or the transactions shorter.
[See all metrics](/features/metrics/).
