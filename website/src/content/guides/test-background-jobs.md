---
order: 3
topic: frameworks
label: "Test with pytest"
title: "How to test background jobs with pytest and asyncio"
description: "Test a job for real with a temporary SQLite file, a worker inside the test and a wait for the result. No mocks, no sleeps and no server."
answer: "Connect a client to a SQLite file in tmp_path, start a worker as an asyncio task, enqueue and wait for the job. The test runs the same code as production in milliseconds."
---

## A complete test

```python
import asyncio
from dataclasses import dataclass

import pytest

from fairlane import Client, JobContext, JobRegistry, JobState, Worker

jobs = JobRegistry()


@dataclass
class Welcome:
    name: str


@jobs.job("welcome", Welcome)
async def welcome(context: JobContext, payload: Welcome) -> str:
    return f"Hello, {payload.name}!"


@pytest.mark.asyncio
async def test_welcome(tmp_path):
    async with Client.connect(f"sqlite:///{tmp_path}/jobs.sqlite3") as client:
        await client.migrate()
        worker = Worker(client, jobs)
        running = asyncio.create_task(worker.run())
        job = await client.enqueue(welcome, Welcome("Ada"), tenant="test")
        done = await client.wait(job.job_id, tenant="test", timeout_seconds=10)
        worker.stop()
        await running
    assert done.state is JobState.SUCCEEDED
    assert welcome.results.decode(done.outcome.result) == "Hello, Ada!"
```

It needs [`pytest-asyncio`](https://pytest-asyncio.readthedocs.io/en/stable/). With `anyio` the mark is `@pytest.mark.anyio`. `client.wait` returns when the job has settled, so there is nothing to sleep for.

## Test the failure too

Let the handler raise and look at `done.state` and `done.outcome.error`. Set `max_attempts=1` on the job, or a `RetryPolicy` with a
short first delay, so that the test does not wait for retries.

## Test only the submission

If a test is about the request and not about the job, start no worker. Submit, then read the job with `client.jobs(tenant="test")`.

## Use your real database where it matters

SQLite is enough for handlers. Test code that enqueues inside your own transaction on the database you deploy, because
transactions begin differently on each.
