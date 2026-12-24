---
order: 2
topic: admin
label: Admin page in your app
title: "Add a job admin page to your FastAPI app"
description: "Mount the Fairlane admin page in FastAPI, Starlette or any ASGI app. One function of yours, the guard, decides who may see, retry or cancel a job."
answer: "Mount fairlane_ui(client, guard=guard) at an address of your choice. Fairlane brings the page and its API. Your guard gets each request and returns the user's name, or None to refuse."
---

## A complete program

Install `fairlane`, `fastapi` and `uvicorn`, and save this as `app.py`:

```python
from contextlib import asynccontextmanager
from dataclasses import dataclass
from html import escape

import fastapi
from fastapi.responses import HTMLResponse, RedirectResponse

from fairlane import Client
from fairlane.ui import Action, fairlane_ui

client = Client.connect("sqlite:///jobs.sqlite3")


@dataclass
class User:
    name: str
    company: str
    is_admin: bool = False


USERS = {"ada": User("ada", "acme", is_admin=True), "grace": User("grace", "acme")}


def logged_in(request: fastapi.Request) -> User | None:
    return USERS.get(request.cookies.get("user", ""))


async def guard(request, action, tenant, owner) -> str | None:
    user = logged_in(fastapi.Request(request.scope))
    if user is None:
        return None
    if user.is_admin:
        return user.name
    if tenant == user.company and action in (Action.VIEW, Action.RETRY):
        return user.name
    return None


@asynccontextmanager
async def lifespan(app: fastapi.FastAPI):
    async with client:
        await client.migrate()
        yield


app = fastapi.FastAPI(lifespan=lifespan)
app.mount("/admin/jobs", fairlane_ui(client, guard=guard))


@app.get("/login/{name}")
async def login(name: str):
    """Stands in for your own login, which asks for a password."""
    answer = RedirectResponse("/admin/jobs/" if name == "ada" else "/jobs")
    answer.set_cookie("user", name, httponly=True, samesite="lax")
    return answer


@app.get("/jobs", response_class=HTMLResponse)
async def company_jobs(request: fastapi.Request):
    user = logged_in(request)
    if user is None:
        raise fastapi.HTTPException(401)
    return f"""<!doctype html>
        <title>Jobs of {escape(user.company)}</title>
        <script type="module" src="/admin/jobs/page/fairlane-ui.js"></script>
        <fairlane-ui api="/admin/jobs" tenant="{escape(user.company)}"></fairlane-ui>"""
```

```sh
uvicorn app:app
```

`/login/ada` shows the page with the work of every company. `/login/grace` shows the jobs of `acme`, with a button to retry and no other.

## What does the guard decide?

Fairlane calls it for every request, with four things:

| Value | What it is |
| --- | --- |
| `request` | What the browser sent. `request.scope` is the ASGI scope, from which your framework builds its own request |
| `action` | What the user wants to do |
| `tenant` | The tenant of the job, `None` for a job without one, or `ALL` when the request asks for every tenant |
| `owner` | The [user the job was started for](/features/my-jobs/), `None` or `ALL` in the same way |

It returns the user's name, which goes into the job's history, or `None` to refuse.

For one job, tenant and owner come from the database and never from the request, so nobody can claim that a job is theirs.

## Which actions are there?

| Action | The user may |
| --- | --- |
| `view` | See jobs with their errors, progress and history, schedules, workers and counts |
| `view_data` | See what a job was given, what it returned and the [kept messages](/docs/jobs/#retries) of its errors |
| `retry` | Give a failed job new attempts |
| `run_now` | Run a job now whose time has not come |
| `cancel` | Cancel a job, or ask a running one to stop |
| `resolve` | Say what happened to an [uncertain job](/features/uncertain-jobs/) |
| `pause_schedule` | Pause a schedule and resume it |
| `change_schedule` | Give a schedule other times, or go back to your app's |
| `add_schedule` | Run the job of an existing schedule at more times |
| `run_schedule` | Run the job of a schedule once, now |
| `delete_schedule` | End a schedule |
| `clean_up` | Count and delete finished work that is old enough |

Fairlane has no roles of its own. The page shows only the buttons that the guard allows, and the API asks the guard again when one is
pressed.

To switch something off for everybody, name it where you mount the page. The guard is then not asked about it:

```python
fairlane_ui(client, guard=guard, disabled=["change_schedule", "add_schedule", "run_schedule"])
```

What a job was given, what it returned and the kept messages of its errors can be private. When the guard refuses `view_data`, they never leave
the server. The text of a `JobFailedError` and of the progress is meant to be shown and is part of `view`, so keep private details out of it.

## Show it in React, Angular or Vue

The page is one web component. Install it from npm and place it on a page of your own:

```sh
npm install fairlane-ui
```

```jsx
import "fairlane-ui";

export const Jobs = () => <fairlane-ui api="/admin/jobs" />;
```

It has no dependencies, takes over your colours and font through CSS properties, and can send a login header with each request. The
[package's README](https://github.com/orwa-mahmoud/fairlane/blob/main/ui/README.md) shows Vue, Angular and TypeScript.

If your website has another address than the API, name it: `fairlane_ui(client, guard=guard, origins=["https://app.example.com"])`. Requests
from any other website are refused.

The browser asks for permission as well, which your framework gives. Without it the page says that the server cannot be reached. In FastAPI:

```python
app.add_middleware(
    CORSMiddleware,  # from fastapi.middleware.cors
    allow_origins=["https://app.example.com"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "DELETE"],
    allow_headers=["*"],
)
```

If your login is a cookie, set `credentials="include"` on the element too.

## Good to know

- Your app's own server answers the requests, so `fairlane[ui]` is not needed.
- The page's files hold no jobs and are sent to everyone. All data comes from the API, behind the guard.
- To let your framework answer a refusal, for example with a redirect to your login, raise its own exception in the guard.
- An open page [updates itself](/features/live-updates/). `live=` chooses how, also with [a live connection of your own](/features/own-live-connection/).
- The page keeps its filters and the open job in your address, in fields that start with `fl-`, so a link to a job works. `address="off"` on the element switches this off.
- To build a page of your own, [call the API yourself](/features/admin-api/).
