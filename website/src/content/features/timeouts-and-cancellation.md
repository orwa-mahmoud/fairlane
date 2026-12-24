---
order: 7
topic: safety
label: Timeouts and cancelling
title: "Stop a background job: timeouts and cancellation"
description: "Give an asyncio job a time limit, cancel one that waits or runs, and learn what a handler can do in its last moments and what cannot be stopped."
answer: "Set timeout_seconds on the job, and cancel with client.cancel() or fairlane cancel. A waiting job ends at once. A running one is asked to stop and ends when its handler has."
---

## Give every job a limit

A handler that waits for ever keeps its slot for ever. Set a limit for each attempt:

```python
from dataclasses import dataclass

import httpx

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()
http = httpx.AsyncClient()


@dataclass
class Page:
    url: str


@jobs.job("fetch", Page, timeout_seconds=30, max_attempts=3)
async def fetch(context: JobContext, page: Page) -> int:
    response = await http.get(page.url)
    return response.status_code
```

An attempt that takes longer is stopped and counts as failed, so it is retried like any other. The time in the queue does not count.

## Cancel a job

```sh
fairlane cancel JOB_ID --tenant acme --actor orla
```

- A **waiting** job is cancelled at once.
- A **running** job is asked to stop. It becomes `cancelled` when its handler has ended.
- If it finishes first, its result stays.
- A job whose **worker is lost** ends at once. It becomes `uncertain` if it was in a step that must not repeat.

## In the handler

An async handler is stopped with `asyncio.CancelledError` at its next `await`. Clean up in `finally`, and do not swallow the
cancellation.

Code that never awaits cannot be interrupted in this way, and it holds up every other job too.
[Move it to a child process](/guides/cpu-bound-jobs/).

## What cannot be stopped

An email that is on its way is on its way. If a step with `repeatable=False` was interrupted, the job becomes `uncertain` instead of being
retried, and [you decide](/guides/avoid-duplicate-side-effects/).
