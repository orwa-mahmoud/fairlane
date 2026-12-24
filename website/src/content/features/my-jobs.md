---
order: 4
topic: admin
label: My jobs
title: "Show users their own background jobs"
description: "Save which user a job was started for, then show each user a page with only their own exports, imports and reports, their progress and their results."
answer: "Submit the job with owner= and your id of the user. Then list with that owner, or place the Fairlane page with the owner set. Your guard makes sure that nobody sees the jobs of others."
---

## Say who a job is for

```python
await client.enqueue(export, Export(year=2026), tenant="acme", owner="user-17")
```

The owner is your own id of the user. Use an id and not an email address, because it is stored with the job and shown to operators.
It is optional, and works with or without a tenant.

## A complete "my jobs" page

Install `fairlane`, `fastapi` and `uvicorn`, and save this as `app.py`:

```python
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from html import escape

import fastapi
from fastapi.responses import HTMLResponse, RedirectResponse

from fairlane import Client, JobContext, JobRegistry
from fairlane.ui import Action, fairlane_ui

jobs = JobRegistry()
client = Client.connect("sqlite:///jobs.sqlite3")
MAY = (Action.VIEW, Action.VIEW_DATA, Action.CANCEL)


@dataclass
class Export:
    year: int


@jobs.job("export", Export)
async def export(context: JobContext, wanted: Export) -> str:
    for month in range(1, 13):
        await asyncio.sleep(1)
        context.progress(100 * month / 12, f"Month {month} of {wanted.year}")
    return f"export-{wanted.year}.csv"


def user_id(request: fastapi.Request) -> str:
    user = request.cookies.get("user")
    if user is None:
        raise fastapi.HTTPException(401)
    return user


async def guard(request, action, tenant, owner) -> str | None:
    user = user_id(fastapi.Request(request.scope))
    return user if tenant == "acme" and owner == user and action in MAY else None


@asynccontextmanager
async def lifespan(app: fastapi.FastAPI):
    async with client:
        await client.migrate()
        yield


app = fastapi.FastAPI(lifespan=lifespan)
app.mount("/jobs", fairlane_ui(client, guard=guard))


@app.get("/login/{user}")
async def login(user: str):
    """Stands in for your own login, which asks for a password."""
    answer = RedirectResponse("/my-jobs")
    answer.set_cookie("user", user, httponly=True, samesite="lax")
    return answer


@app.post("/exports")
async def start(request: fastapi.Request):
    await client.enqueue(export, Export(2026), tenant="acme", owner=user_id(request))
    return RedirectResponse("/my-jobs", status_code=303)


@app.get("/my-jobs", response_class=HTMLResponse)
async def my_jobs(request: fastapi.Request):
    return f"""<!doctype html>
        <title>My jobs</title>
        <script type="module" src="/jobs/page/fairlane-ui.js"></script>
        <form method="post" action="/exports"><button>Export 2026</button></form>
        <fairlane-ui api="/jobs" tenant="acme" owner="{escape(user_id(request))}"></fairlane-ui>"""
```

Start the website and, in a second terminal, a worker:

```sh
uvicorn app:app
```

```sh
FAIRLANE_DATABASE_URL=sqlite:///jobs.sqlite3 fairlane worker app:jobs
```

Open `/login/user-17` and press the button. Then open `/login/user-18` in a private window: that user sees none of it.

`tenant` and `owner` on the page say what it shows. The guard is what protects the jobs, because anyone can change the address of a request.

## Build the list yourself

```python
mine = await client.jobs(tenant="acme", owner=user.id, limit=20)
```

Before you show a single job, compare its owner with the user:

```python
job = await client.get(job_id, tenant="acme")
if job is None or job.submission.owner != user.id:
    raise HTTPException(404)
```

## Does the owner change which job runs next?

No. The owner is for finding jobs and for access. [Limits and turns](/features/tenant-fairness/) are for tenants. If your app has users and no
companies, and each user should have a limit, use the user as the tenant.
