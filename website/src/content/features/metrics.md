---
order: 3
topic: operation
label: Metrics
title: "Monitor Python background jobs with Prometheus"
description: "The metrics a Fairlane worker offers, how to serve them, and four alerts that tell you about a stuck queue before your users do."
answer: "Give the worker a Metrics observer and serve metrics.prometheus() from an endpoint of your own. Alert on the oldest wait and on failures and not on the length of the queue."
---

## Collect and serve

```python
from fairlane import Metrics, Worker

metrics = Metrics()
worker = Worker(client, jobs, observers=[metrics])
```

`metrics.prometheus()` returns the text that Prometheus reads. Serve it from the process that runs the worker, for example with a small route in the same event
loop:

```python
import asyncio


async def serve(reader, writer):
    await reader.readuntil(b"\r\n\r\n")
    body = metrics.prometheus().encode()
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n")
    writer.write(b"Connection: close\r\n\r\n" + body)
    await writer.drain()
    writer.close()


server = await asyncio.start_server(serve, "127.0.0.1", 9100)
```

## Every metric

| Metric | What it tells you |
| --- | --- |
| `fairlane_oldest_wait_seconds` | How long the oldest waiting job has waited |
| `fairlane_waiting_jobs` | Why the next jobs in line do not start, and how many of them. It is not the [length of the queue](#the-length-of-the-queue) |
| `fairlane_start_delay_seconds` | How long jobs waited before they started |
| `fairlane_attempts_total` | Attempts by kind, lane and outcome |
| `fairlane_lost_jobs_total` | Jobs that failed for good or became uncertain because their worker is gone, by kind, lane and outcome |
| `fairlane_attempt_duration_seconds` | How long attempts take |
| `fairlane_running_jobs` | How many jobs each worker runs |
| `fairlane_reserved`, `fairlane_capacity` | How full each worker is |
| `fairlane_worker_info` | The mode of each worker |
| `fairlane_lane_kept`, `fairlane_lane_most` | What is always free for a lane, and the most it may use |
| `fairlane_compute_reserved`, `fairlane_compute_most` | What calculation jobs use, and the most they may |
| `fairlane_pool_waiting` | Requests that wait for a database connection |
| `fairlane_pool_size`, `fairlane_pool_in_use` | Connections that are open and those in use |
| `fairlane_pool_lent_total`, `fairlane_pool_lent_seconds_total` | How often connections were used, and for how long |
| `fairlane_wakeups_degraded` | 1 while Redis is unreachable |
| `fairlane_events_dropped_total` | Events that a slow observer missed |

Labels are kinds, lanes, outcomes, reasons and workers. Tenants and ids are never labels, because each would add a new series. The reasons are
those of [`fairlane explain`](/features/explain/), and `held`, which means that room is being collected for [a large job](/features/large-jobs/).

## The length of the queue

A worker looks at the next jobs in line and never counts the whole queue. Behind 3,000 waiting jobs `fairlane_waiting_jobs` can say 8. When you need
the length, for example to start more workers, count:

```python
from fairlane import ALL, JobState

counts = await client.counts(tenant=ALL, stop_at=10_000)
print(counts.get(JobState.WAITING, 0))
```

Each state is counted up to `stop_at`, so 10,000 then means at least that many.

## Four useful alerts

1. The oldest interactive job has waited longer than your users should.
2. The share of failed attempts of a kind is much higher than usual.
3. No attempt has ended for some minutes although jobs are waiting.
4. Any job is `uncertain`. Ask `fairlane list --state uncertain --all-tenants` on a schedule, since somebody has to decide.

A long queue alone is no alarm. Fifty thousand waiting exports are fine as long as replies start at once.

## Your own events

An observer can be any function that receives typed events. Use it for traces, with the `correlation_id` you gave when you submitted. Observers run in the background, so
a slow one loses events and never delays a job.
