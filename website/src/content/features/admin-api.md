---
order: 3
topic: admin
label: Admin API
title: "Job queue API for your own admin frontend"
description: "Build your own page for background jobs: list, count, retry, cancel and resolve jobs over HTTP and JSON, with your own login and rules on every request."
answer: "Mount fairlane_ui in your app and call the addresses below its api/ path. They return JSON, and your guard is asked before each answer."
---

## A complete program

Install `fairlane`, `fastapi` and `uvicorn`, and save this as `app.py`. It holds the API and a small page that uses it:

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from fairlane import Client
from fairlane.ui import fairlane_ui

client = Client.connect("sqlite:///jobs.sqlite3")

PAGE = """<!doctype html>
<title>Failed jobs</title>
<h1>Failed jobs</h1>
<ul></ul>
<script type="module">
  const list = document.querySelector("ul");

  async function call(path, body) {
    const options = body && { method: "POST", body: JSON.stringify(body) };
    const answer = await fetch(`/admin/jobs/api/${path}`, options);
    const document = await answer.json();
    if (!answer.ok) throw new Error(document.error);
    return document;
  }

  async function show() {
    const { jobs } = await call("jobs?all_tenants=true&state=failed");
    list.replaceChildren(...jobs.map(line));
  }

  function line(job) {
    const item = document.createElement("li");
    const button = document.createElement("button");
    item.append(`${job.kind}: ${job.error} `, button);
    button.textContent = "Retry";
    button.onclick = async () => {
      const which = new URLSearchParams({ id: job.id });
      if (job.tenant !== null) which.set("tenant", job.tenant);
      await call(`job/retry?${which}`, { generation: job.generation });
      await show();
    };
    return item;
  }

  show();
</script>"""


async def guard(request, action, tenant, owner) -> str | None:
    return "ada"  # Your own login goes here. This line lets everyone in.


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with client:
        await client.migrate()
        yield


app = FastAPI(lifespan=lifespan)
app.mount("/admin/jobs", fairlane_ui(client, guard=guard))


@app.get("/", response_class=HTMLResponse)
async def page() -> str:
    return PAGE
```

```sh
uvicorn app:app
```

The [guard](/features/admin-page-in-your-app/#what-does-the-guard-decide) is the same function that the ready page uses.

## The addresses

They are below the address of the mount, for example `/admin/jobs/api/jobs`.

| Address | Method | Fields in the address | Fields in the body |
| --- | --- | --- | --- |
| `api/actions` | GET | whose | |
| `api/jobs` | GET | whose, `state` (may be repeated), `kind`, `error`, `error_code`, `id`, `since`, `until`, `before`, `limit` | |
| `api/jobs/page` | GET | the same without `before`, and `page`, `sort`, `order` | |
| `api/jobs/retry`, `api/jobs/cancel` | POST | | `jobs`, `reason` |
| `api/reasons` | GET | the same as `api/jobs`, without `before` and `limit` | |
| `api/counts` | GET | whose, `since`, `until`, `stop_at` | |
| `api/activity` | GET | whose, `stop_at` | |
| `api/changes` | GET | whose | |
| `api/job` | GET | `id`, `tenant` | |
| `api/job/data` | GET | `id`, `tenant` | |
| `api/job/retry` | POST | `id`, `tenant` | `generation`, `reason` |
| `api/job/run-now` | POST | `id`, `tenant` | `reason` |
| `api/job/cancel` | POST | `id`, `tenant` | `reason` |
| `api/job/resolve` | POST | `id`, `tenant` | `generation`, `outcome`, `reason` |
| `api/schedules` | GET | whose | |
| `api/schedule` | GET, DELETE | `name`, `tenant` | |
| `api/schedule/pause`, `api/schedule/resume` | POST | `name`, `tenant` | |
| `api/schedule/preview` | GET | `name`, `tenant`, `rule`, `zone` | |
| `api/schedule/change` | POST | `name`, `tenant` | `rule`, `zone` |
| `api/schedule/restore` | POST | `name`, `tenant` | |
| `api/schedule/add` | POST | `name`, `tenant` | `name`, `rule`, `zone` |
| `api/schedule/run` | POST | `name`, `tenant` | `reason` |
| `api/workers` | GET | | |
| `api/clean-up` | GET | `tenant` or `all_tenants` | |
| `api/clean-up`, `api/clean-up/preview` | POST | `tenant` or `all_tenants` | `succeeded_days`, `failed_days`, `history_days`, `key_days`, `event_days`, `refused_days` |

"Whose" stands for `tenant` or `all_tenants=true`, and `owner`. Leaving the tenant out means the work without a tenant, never everybody's.

- `since` and `until` are times such as `2026-12-23T08:00:00Z`. They choose the jobs submitted from `since` on and before `until`.
- A job's `worker_lost_at` is `null`, or the time since which its worker is gone and no other has taken the job over. Its `state` is still
  `running` then.
- `api/jobs/page` is for a table with pages. `sort` is `submitted`, `state`, `kind`, `tenant`, `owner`, `attempts` or `time`, and `order`
  is `asc` or `desc`. The answer has the `total` of jobs, up to 10,000. When `more` is `true` there are others, and the pages and the
  order are about the newest 10,000, or the oldest 10,000 with `sort=submitted` and `order=asc`. `searched_to` is `null`, or the time up to
  which a search for a kind or an error has looked.
- `api/jobs` is for a program that reads a whole list. It holds up to 50 jobs, newest first, or as many as `limit` says, up to 500. For the next page send its `next_before` as `before`.
  When it is `null`, the list is complete.
- `error` finds the jobs whose latest error begins with this text, and `error_code` those whose latest error has exactly this code. A search for a kind, an error or its code can return fewer jobs than a page holds,
  or none, before it has seen the whole queue. Go on while `next_before` is not `null`.
- `api/reasons` groups the newest 500 jobs of a list by their kind and error.
- `api/activity` counts the jobs that succeeded and failed in each two minutes of the last hour.
- `api/changes` is a [stream](/features/live-updates/#what-does-the-server-send) that says when to load again. It exists with
  `live=Live.SSE`.
- `generation` comes from the job you showed. If the job has changed since, the answer is 409 and nothing happens.
- `jobs` is a list of up to 100 jobs, each with its `id`, `tenant` and `generation`. The answer has a line for each one, with its new state
  or the reason why it was left as it is. The guard is asked about each job. When the database fails half way, the answer ends with the last
  job that was looked at. Send the others again.
- `reason` is optional and goes into the [history](/features/job-history/).
- `api/schedule/add` runs the job of the schedule in the address at more times, under the name in the body. `api/schedule/run` answers with
  the `job_id`. A schedule whose times were changed has the app's own in `app_rule` and `app_zone`, and an added one names the first in `copy_of`.
- `outcome` is `continue`, `repeat`, `succeeded` or `failed`. The [page on uncertain jobs](/features/uncertain-jobs/) says what each one means.

## When something is refused

The answer has a status and one sentence that you can show to the user:

```json
{"error": "You are not allowed to do this."}
```

| Status | Meaning |
| --- | --- |
| 400 | A field is missing, misspelled or wrong |
| 403 | The guard said no, or the request came from another website |
| 404 | There is no such job or schedule |
| 409 | The job changed, its state does not allow this, or the schedule's name or times are taken |
| 503 | The database did not answer |

A user who may see only some of a tenant's jobs gets 403 for a job that does not exist too, so the answer gives nothing away.

## Call it from a script

[`fairlane ui`](/features/admin-page/) serves the same API with a name and a password:

```sh
curl -u "admin:$FAIRLANE_UI_PASSWORD" 'http://127.0.0.1:8000/api/counts?all_tenants=true'
```

For a script on the server itself the [`fairlane` command](/docs/reference/command-line/) with `--json` is simpler.
