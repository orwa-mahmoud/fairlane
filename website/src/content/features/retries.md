---
order: 5
topic: safety
label: Retries
title: "Retry background jobs with exponential backoff"
description: "Set how often a job is retried and how long it waits, obey a rate limit's retry time, and stop at once when another attempt cannot help."
answer: "Fairlane retries a failed job by itself, after a delay that doubles from 1 second up to 5 minutes. Change it with RetryPolicy, and raise JobFailedError to decide in the handler."
---

## What happens by default

A job that raises is tried again, three times in all. The delay starts at one second, doubles each time and stops growing at five
minutes. Each delay is shortened by a random part of up to half, so jobs that failed together do not all come back together.

## Choose your own

```python
from dataclasses import dataclass

import httpx

from fairlane import JobContext, JobRegistry, RetryPolicy
from fairlane.errors import JobFailedError

jobs = JobRegistry()
http = httpx.AsyncClient()


@dataclass
class Sync:
    account: int


@jobs.job(
    "sync-account",
    Sync,
    max_attempts=8,
    retry=RetryPolicy(
        first_delay_seconds=5, multiplier=3, longest_delay_seconds=3600
    ),
)
async def sync_account(context: JobContext, sync: Sync) -> None:
    response = await http.get(f"https://api.example.com/accounts/{sync.account}")
    if response.status_code == 404:
        raise JobFailedError("no such account", retry=False)
    if response.status_code == 429:
        raise JobFailedError("rate limited", retry_after_seconds=60)
    response.raise_for_status()
```

- **`retry=False`** ends the job now. Use it when the input is wrong, because no attempt will change that.
- **`retry_after_seconds`** waits as long as the other side asked for.
- Any other exception follows the policy.

## What an attempt repeats

The whole handler runs again. Wrap a piece that is slow or costs money in a step, and later attempts reuse its result:

```python
rows = await context.step("load", lambda: load_rows(7))
```

Mark a step that must not run twice with [`repeatable=False`](/guides/avoid-duplicate-side-effects/).

## After the last attempt

The job is `failed` and stays in the database until you clean up. [Find it and give it new attempts](/guides/failed-jobs/) when the cause is
repaired.
