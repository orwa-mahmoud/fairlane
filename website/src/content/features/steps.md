---
order: 3
topic: safety
label: Steps
title: "Steps: go on where a job stopped"
description: "Store the result of each slow part of a job. After a failure or a crash, the next attempt reuses the finished parts and goes on with the one that failed."
answer: "Wrap a slow or expensive part in context.step(). Its result is stored in your database, and later attempts of the job return it without running the part again."
---

## Store what is done

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Import:
    pages: int


@jobs.job("import", Import)
async def run_import(context: JobContext, payload: Import) -> int:
    rows = []
    for number in range(payload.pages):
        rows += await context.step(f"page-{number}", lambda: load(number))
    return await context.step("store", lambda: store(rows))
```

`load` and `store` are async functions of your own. With three pages and a `store` that failed the first time, they ran in this
order:

```text
load-0  load-1  load-2  store  store
```

The second attempt loaded nothing again.

## Rules for a step

- **Give each step its own name.** A second step with the same name returns the result of the first one. In a loop, put the number
  in the name.
- **Return plain data**, such as text, numbers, lists and dictionaries. It is stored as JSON.
- **Code outside a step runs in every attempt.** Keep it cheap and without effects.
- **Keep the names when you change the handler.** A job that is under way finds its results by name.

A step can still run twice if the worker dies after acting and before the result is stored. If that must not happen, mark it with
[`repeatable=False`](/features/uncertain-jobs/).

## Steps or several jobs?

Use steps for parts that follow each other and belong together. Use several jobs if the parts can run at the same time, need
different amounts of CPU and memory, or should fail on their own.

Steps are for async handlers. A job in a [child process](/guides/cpu-bound-jobs/) has none.
