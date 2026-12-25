---
order: 1
topic: resources
label: Run CPU-heavy jobs
title: Run CPU-heavy jobs without blocking asyncio
description: A long computation in an async handler stops every other job in the process. Give it the compute profile and it runs in a child process instead.
answer: Register the job with profile=Profile.COMPUTE and write a plain function. Fairlane runs it in a child process and keeps the event loop free. FAIRLANE_COMPUTE_MAX limits how many run at once.
---

## The problem

Async handlers share one event loop. While one of them renders a report for four seconds, no other handler
moves, no lease is renewed and no reply is sent. Python's own documentation
[warns about it](https://docs.python.org/3/library/asyncio-dev.html#running-blocking-code).

## Move the work to a child process

```python
@jobs.job(
    "report",
    Report,
    profile=Profile.COMPUTE,
    lane=Lane.HEAVY,
)
def build_report(context: ComputeContext, report: Report) -> float: ...
```

- The handler is a plain function, not an async one.
- Define it at the top level of a module that can be imported, because the child imports it by name.
- Start your program below `if __name__ == "__main__":`. The child imports the program too, and must not run it again.

## Limit how many run at once

```ini
FAIRLANE_JOBS_AT_ONCE=60
FAIRLANE_COMPUTE_MAX=2
```

60 jobs run at once, and at most 2 of them in child processes. Choose about as many as the server has cores to
spare. Without the second line these jobs count like all others, and 60 of them could start 60 processes.

When jobs differ much in size, count [CPU and memory](/features/resource-budgets/) instead. If a child ends
unexpectedly, it crashed or was stopped for using too much memory.

## Which jobs need it?

Work that keeps a processor busy: drawing a PDF, resizing images, reading a large file. A call to a database or an
AI service only waits, and needs no process of its own.

## Use the database from the child

The child gets the job's identity and payload, and no database connection. It asks its worker to run
[registered operations](/docs/jobs/#use-the-database-in-a-handler), which take and return plain values, lists,
tuples, sets and dictionaries. Pass the fields of a dataclass and the value of an enum. Each call may carry about
as much as a payload, 64 KiB by default, so read a large table in several calls.

## Waiting is not computing

A call that waits without `await`, such as `requests.get(...)`, blocks the event loop too, but it needs a thread and no
process: `await asyncio.to_thread(requests.get, url, timeout=30)`.

An async handler that waits for a slow service needs no child process. On a worker with CPU and memory, lend its
CPU to others during the wait:

```python
async with context.waiting():
    answer = await service.ask(question)
```

## Try it

The [complete program](/docs/examples/#reports) keeps a report busy in a child process and prints how fast a
reply is answered meanwhile.
