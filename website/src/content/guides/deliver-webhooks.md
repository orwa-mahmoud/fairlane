---
order: 2
topic: tasks
label: "Deliver webhooks"
title: "Deliver webhooks reliably from Python"
description: "Send webhooks with retries, a stable event id, the right order and fairness between tenants, from the database your application already has."
answer: "Make each delivery a job with many attempts and a growing delay, send operation_key as the event id, and name the workspace as the tenant, so that a limit keeps one dead endpoint from delaying the others."
---

## What a good delivery needs

An endpoint is slow, returns 500 for an hour or disappears. The sender has to try again for a day, tell the receiver which deliveries are the same, and keep one
broken endpoint from holding up all others.

```python
from dataclasses import dataclass

import httpx

from fairlane import JobContext, JobRegistry, RetryPolicy
from fairlane.errors import JobFailedError

jobs = JobRegistry()
http = httpx.AsyncClient()


@dataclass
class Delivery:
    url: str
    event: str
    body: str


@jobs.job(
    "deliver-webhook",
    Delivery,
    max_attempts=20,
    timeout_seconds=15,
    retry=RetryPolicy(first_delay_seconds=10, longest_delay_seconds=14400),
)
async def deliver(context: JobContext, delivery: Delivery) -> int:
    async with context.waiting():
        response = await http.post(
            delivery.url,
            content=delivery.body,
            headers={"Webhook-Id": context.operation_key("deliver")},
        )
    if response.status_code == 410:
        raise JobFailedError("the endpoint is gone", retry=False)
    response.raise_for_status()
    return response.status_code


await client.enqueue(
    deliver,
    Delivery("https://example.com/hook", "order.paid", "{}"),
    tenant="acme",
    ordering_key="hook-1",
)
```

## What each part does

- **`tenant`** is the workspace that owns the endpoint. Set [a limit for each tenant](/features/tenant-limits/), and one with a thousand waiting deliveries
  does not delay the others. Without a limit, a worker that counts jobs delivers first in, first out.
- **`operation_key`** is the same in every attempt, so the receiver can ignore a repeat.
- **`ordering_key`** keeps the events of one endpoint in order. It also means that later events wait while an earlier one is retried. Leave it out if the receiver
  can handle events in any order.
- **`context.waiting()`** lends the job's CPU to others while the endpoint takes its time.

## Before you go live

Refuse addresses inside your own network, because tenants choose these URLs. Sign the body, so that the receiver knows it came from you. Fairlane does neither for
you.

## A delivery log for each tenant

Each attempt is in the job's history. `client.history(job_id, tenant="acme")` gives you what a delivery log on your settings page needs.
