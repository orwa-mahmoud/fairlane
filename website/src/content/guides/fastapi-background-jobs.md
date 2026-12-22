---
order: 1
topic: frameworks
label: "FastAPI"
title: "FastAPI background jobs that survive a restart"
description: "BackgroundTasks run in the web process and disappear with it. Store FastAPI jobs in your database, return 202 with an id and let a worker run them."
answer: "Use BackgroundTasks for small work you can afford to lose. For anything else open a Fairlane client in the lifespan, enqueue in the route, and run the jobs in a separate worker process."
---

## What BackgroundTasks does

FastAPI's `BackgroundTasks` runs a function after the response, in the same process. If that process is restarted, crashes or is
scaled down, the work is gone and nobody knows. FastAPI's own documentation
[suggests a queue](https://fastapi.tiangolo.com/tutorial/background-tasks/#caveat) for heavy work.

## Store the job instead

Save this as `app.py`:

```python
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import FastAPI, HTTPException

from fairlane import Client, JobContext, JobRegistry

jobs = JobRegistry()
client = Client.connect("sqlite:///jobs.sqlite3")


@dataclass
class Welcome:
    user_id: int


@jobs.job("welcome", Welcome)
async def send_welcome(context: JobContext, welcome: Welcome) -> None: ...


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with client:
        await client.migrate()
        yield


app = FastAPI(lifespan=lifespan)


@app.post("/users/{user_id}/welcome", status_code=202)
async def welcome(user_id: int) -> dict[str, str]:
    job = await client.enqueue(
        send_welcome,
        Welcome(user_id),
        tenant="shop",
        idempotency_key=f"welcome-{user_id}",
    )
    return {"job_id": job.job_id}


@app.get("/jobs/{job_id}")
async def state(job_id: str) -> dict[str, str]:
    job = await client.get(job_id, tenant="shop")
    if job is None:
        raise HTTPException(404)
    return {"state": job.state}
```

A client that repeats the request gets the same job, because the key is the same.

## Run the worker

```sh
uvicorn app:app
```

```sh
FAIRLANE_DATABASE_URL=sqlite:///jobs.sqlite3 fairlane worker app:jobs
```

The worker is a process of its own, so a busy job cannot slow down a request, and either can be restarted alone.

## In production

- Run `fairlane migrate` once per deployment and not in the lifespan, so that the web process needs no right to change tables.
- Take the tenant from the signed-in user and never from the request body.
- Reading a job needs its tenant, so one customer cannot look up another's job by id.
- To store a row and its job together, [use one transaction](/features/transactional-enqueue/) or your
  [SQLAlchemy session](/guides/sqlalchemy-transaction/).
