---
order: 6
topic: admin
label: Your own live connection
title: "Send job updates over your own WebSocket"
description: "Your app has a WebSocket already? Read the changes of background jobs from Fairlane, send them to the right users, and tell the page to load again."
answer: "Loop over client.changes() in your web server. Each change has the job's id, kind, state, tenant and owner. Send it over your connection, and call reload() on the page."
---

## On the server

```python
async for change in client.changes():
    await my_connection.send(change.owner, {"job": change.job_id, "state": change.state.value})
```

You hear of each job that is submitted, starts, makes progress, loses its worker, ends, is cancelled or is repaired, whichever process did it. A change holds no
payload and no result.

## In the browser

```js
myConnection.on("job", () => document.querySelector("fairlane-ui").reload());
```

The page loads its list again and keeps the filters, the open job and the place in the list. Set `live=Live.OFF` where you mount it, so that
it opens no connection of its own.

## A complete program

Install `fairlane`, `fastapi` and `uvicorn[standard]`, and save this as `app.py`:

```python
import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from html import escape

import fastapi
from fastapi.responses import HTMLResponse, RedirectResponse

from fairlane import Client, JobContext, JobRegistry
from fairlane.ui import Action, Live, fairlane_ui

jobs = JobRegistry()
client = Client.connect("sqlite:///jobs.sqlite3")
open_pages: defaultdict[str, set[fastapi.WebSocket]] = defaultdict(set)


@dataclass
class Export:
    year: int


@jobs.job("export", Export)
async def export(context: JobContext, wanted: Export) -> str:
    for month in range(1, 13):
        await asyncio.sleep(1)
        context.progress(100 * month / 12, f"Month {month} of {wanted.year}")
    return f"export-{wanted.year}.csv"


async def tell_users() -> None:
    async for change in client.changes():
        for page in tuple(open_pages.get(change.owner or "", ())):
            try:
                await page.send_text(change.job_id)
            except (RuntimeError, fastapi.WebSocketDisconnect):
                open_pages[change.owner or ""].discard(page)  # It has just gone.


def user_id(connection: fastapi.Request | fastapi.WebSocket) -> str:
    user = connection.cookies.get("user")
    if user is None:
        raise fastapi.HTTPException(401)
    return user


async def guard(request, action, tenant, owner) -> str | None:
    user = user_id(fastapi.Request(request.scope))
    return user if owner == user and action in (Action.VIEW, Action.CANCEL) else None


@asynccontextmanager
async def lifespan(app: fastapi.FastAPI):
    async with client:
        await client.migrate()
        telling = asyncio.create_task(tell_users())
        yield
        telling.cancel()


app = fastapi.FastAPI(lifespan=lifespan)
app.mount("/jobs", fairlane_ui(client, guard=guard, live=Live.OFF))


@app.websocket("/live")
async def live(page: fastapi.WebSocket) -> None:
    pages = open_pages[user_id(page)]
    await page.accept()
    pages.add(page)
    try:
        async for _ in page.iter_text():
            pass
    finally:
        pages.discard(page)


@app.get("/login/{user}")
async def login(user: str):
    """Stands in for your own login, which asks for a password."""
    answer = RedirectResponse("/my-jobs")
    answer.set_cookie("user", user, httponly=True, samesite="lax")
    return answer


@app.post("/exports")
async def start(request: fastapi.Request):
    await client.enqueue(export, Export(2026), owner=user_id(request))
    return fastapi.Response(status_code=204)


@app.get("/my-jobs", response_class=HTMLResponse)
async def my_jobs(request: fastapi.Request):
    return f"""<!doctype html>
        <title>My jobs</title>
        <script type="module">
          import "/jobs/page/fairlane-ui.js";
          const page = document.querySelector("fairlane-ui");
          const connect = () => {{
            const live = new WebSocket("/live");
            live.onopen = live.onmessage = () => page.reload();
            live.onclose = () => setTimeout(connect, 2000);
          }};
          connect();
          document.querySelector("button").onclick = () => fetch("/exports", {{ method: "POST" }});
        </script>
        <button>Export 2026</button>
        <fairlane-ui api="/jobs" owner="{escape(user_id(request))}"></fairlane-ui>"""
```

Start the website and, in a second terminal, a worker:

```sh
uvicorn app:app
```

```sh
FAIRLANE_DATABASE_URL=sqlite:///jobs.sqlite3 fairlane worker app:jobs
```

Open `/login/user-17` and press the button. The bar moves without another click.

## Good to know

- **Each process of your web server needs its own loop**, because it sends to the pages that are connected to it.
- **Many loops cost no more than one.** A process looks at the database once a second, however many loops and open pages it has.
- **A slow reader slows nobody down.** If a job changes again before you have read its last change, you get only the newest state.
- **After the database was away** the loop goes on and tells you what changed in the meantime.
- **After your process restarts** it starts with the present. So let the page load again when it connects, as the program does.
