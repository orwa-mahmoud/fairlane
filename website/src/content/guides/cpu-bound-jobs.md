---
order: 1
topic: resources
label: Run CPU-heavy jobs
title: Run CPU-heavy jobs without blocking asyncio
description: A long computation in an async handler stops every other job in the process. Give it the compute profile and it runs in a child process instead.
answer: Register the job with profile=Profile.COMPUTE and write a plain function. Fairlane runs it in a child process, counts its CPU and memory, and keeps the event loop free.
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
    demand=Resources(cpu_millicores=1000, memory_mib=512, tasks=1, processes=1),
)
def build_report(context: ComputeContext, report: Report) -> float: ...
```

- The handler is a plain function, not an async one.
- Define it at the top level of a module that can be imported, because the child imports it by name.
- `demand` says what one job needs. A job starts only when that much of the worker's budget is free.

## Set the worker's budget

```sh
fairlane worker app:jobs --cpu-millicores 4000 --memory-mib 4096 --processes 2
```

These amounts are used for planning. Your container or operating system has to enforce them. If a child ends
unexpectedly, it crashed or was stopped for using too much memory. Raise the job's `memory_mib` and the
container's limit.

## Use the database from the child

The child gets the job's identity and payload, and no database connection. It asks its worker to run
[registered operations](/docs/jobs/#use-the-database-in-a-handler).

## Waiting is not computing

An async handler that waits for a slow service needs no child process. Lend its CPU to others during the wait:

```python
async with context.waiting():
    answer = await service.ask(question)
```

## Try it

The [complete program](/docs/examples/#reports) keeps a report busy in a child process and prints how fast a
reply is answered meanwhile.
