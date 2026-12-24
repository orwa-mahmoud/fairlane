---
order: 4
topic: tasks
label: "Call AI models"
title: "Run LLM calls as background jobs in Python"
description: "Calls to AI models are slow, costly and rate limited. Queue them, wait without blocking others, obey retry times and do not pay twice for one answer."
answer: "Make the call in a step, so that a retry reuses an answer you already paid for. Wrap the wait in context.waiting(), and raise JobFailedError with retry_after_seconds when you are rate limited."
---

## Slow, costly and rate limited

An answer can take a minute. A request that waits for it ties up a connection and dies with the browser tab. A plain retry pays for the same answer again.

```python
from dataclasses import dataclass

import httpx

from fairlane import JobContext, JobRegistry, Lane
from fairlane.errors import JobFailedError

jobs = JobRegistry()
http = httpx.AsyncClient()


@dataclass
class Question:
    ticket: int
    text: str


@jobs.job(
    "draft-reply",
    Question,
    lane=Lane.INTERACTIVE,
    max_attempts=5,
    timeout_seconds=180,
)
async def draft_reply(context: JobContext, question: Question) -> str:
    async def ask() -> str:
        async with context.waiting():
            response = await http.post("https://api.example.com/answers", json={"q": question.text})
        if response.status_code == 429:
            raise JobFailedError("rate limited", retry_after_seconds=30)
        response.raise_for_status()
        return response.text

    answer = await context.step("ask", ask)
    # Store or send the answer here. If that fails, the next attempt does not ask again.
    return answer
```

## What each part does

- **`context.step`** stores the answer. If a later line fails, the next attempt starts with it.
- **`context.waiting()`** lends the job's CPU to others, because waiting for a service is not computing.
- **`retry_after_seconds`** waits as long as the service asked for.
- **`timeout_seconds`** ends a call that hangs.

If the worker dies during the call, the call is made again. The service may charge for both.

## Many tenants, one quota

The quota at the model's provider is shared by everybody. [Limit each tenant](/features/tenant-limits/), so that one tenant's import of ten thousand tickets does
not use it up. Put questions that someone waits for in the interactive lane, imports in the standard lane, and
[keep room for the first](/features/priority-lanes/).

## No pool full of waiting jobs

Load what you need, let go of the database, and then ask. [A handler never holds a connection](/guides/connection-pool-exhaustion/), so a hundred open calls take none.

Payloads and results are readable JSON in your database. Think about what users write in a prompt before you
[decide how long to keep it](/features/retention/).
