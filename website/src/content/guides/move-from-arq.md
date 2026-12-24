---
order: 4
topic: choosing
label: "Move from arq"
title: "Move asyncio jobs from arq to your own database"
description: "arq is in maintenance only mode. Translate its functions, deferred jobs, unique job ids, cron and WorkerSettings to Fairlane and drop the Redis dependency."
answer: "arq functions are already async, so most of the work is giving each one a dataclass payload and a name. Job ids become idempotency keys and cron entries become schedules in your database."
---

arq's README says that the project is
[in maintenance only mode](https://github.com/python-arq/arq/issues/510). Its style is close to Fairlane's: async handlers, and
jobs that may run again.

## What corresponds to what

| In arq | In Fairlane |
| --- | --- |
| `async def work(ctx, a, b)` | `async def work(context, payload)` |
| `await pool.enqueue_job("work", 1, 2)` | `await client.enqueue(work, Payload(1, 2), tenant="shop")` |
| `_job_id="x"` | `idempotency_key="x"` |
| `_defer_by=60`, `_defer_until=...` | `due_at=` with a time zone |
| `raise Retry(defer=10)` | `raise JobFailedError("busy", retry_after_seconds=10)` |
| `cron(work, hour=9, minute=0)` | `client.schedule(work, ..., rule="0 9 * * *")` |
| `max_jobs`, `job_timeout` | `FAIRLANE_JOBS_AT_ONCE`, `timeout_seconds=` |
| `on_startup`, `ctx["db"]` | Open it in your module, or register [database operations](/docs/jobs/#use-the-database-in-a-handler) |

## A function, before and after

```python
from dataclasses import dataclass

import httpx

from fairlane import JobContext, JobRegistry
from fairlane.errors import JobFailedError

jobs = JobRegistry()
http = httpx.AsyncClient()


@dataclass
class Download:
    url: str


@jobs.job("download", Download, timeout_seconds=60)
async def download(context: JobContext, payload: Download) -> int:
    response = await http.get(payload.url)
    if response.status_code == 429:
        raise JobFailedError("rate limited", retry_after_seconds=60)
    return len(response.content)


await client.enqueue(
    download,
    Download("https://example.com"),
    tenant="shop",
    idempotency_key="example",
)
```

An idempotency key is remembered after the job has ended too, until you [clean it up](/features/retention/).

## Move without losing jobs

Start a Fairlane worker beside the arq worker, switch the callers, and stop arq when its queue is empty. Nothing is read from
Redis, so jobs that arq already holds stay there until arq has run them.
