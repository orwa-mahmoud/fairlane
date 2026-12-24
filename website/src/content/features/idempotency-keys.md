---
order: 4
topic: safety
label: Idempotency keys
title: "Prevent duplicate background jobs with a key"
description: "A double click, a retried request or a repeated webhook can queue the same work twice. Give the submission an idempotency key and get the first job back."
answer: "Pass idempotency_key to client.enqueue(). The same tenant, kind and key return the job that already exists, and a different payload under the same key is refused."
---

## Where duplicates come from

A user clicks twice. A proxy repeats a request that timed out. A payment provider delivers a webhook again. Your code does its work
correctly each time, and two jobs are queued.

## Name the work

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Invoice:
    order: int


@jobs.job("create-invoice", Invoice)
async def create_invoice(context: JobContext, invoice: Invoice) -> None: ...


first = await client.enqueue(
    create_invoice, Invoice(order=7), tenant="shop", idempotency_key="invoice-7"
)
again = await client.enqueue(
    create_invoice, Invoice(order=7), tenant="shop", idempotency_key="invoice-7"
)
assert again.job_id == first.job_id
```

The database enforces it, so it also holds when two servers submit in the same moment.

## Choose a good key

| Source | Key |
| --- | --- |
| Something that happens once per order | `invoice-7` |
| A webhook | The id of the event that the sender gave it |
| A daily summary | `summary-2026-12-22` |
| A button | An id that the page created before the click |

Do not use the current time or a random value made on the server. Both differ in the repeated request.

## When the same key carries different work

The same key with another payload raises `IdempotencyConflictError`, which names the existing job. That protects you from a bug that
would silently drop work.

## Find the job by its key

```python
job = await client.find("create-invoice", idempotency_key="invoice-7", tenant="shop")
```

It returns the job, or `None` if there is none. In the handler, `context.idempotency_key` holds the key.

## When another transaction is saving the same key

Submitting [in your own transaction](/features/transactional-enqueue/) waits until the other one has ended. Pass `wait_for_key=False`, and you
get `IdempotencyKeyBusyError` at once instead. Nothing was saved, and [you can try again later](/docs/jobs/#a-key-that-is-being-saved).

## How long a key is remembered

Keys stay after the job has ended. A [clean-up](/features/retention/) removes those older than 30 days unless you say otherwise, and then the
same request creates a new job. Keep them longer than any caller may retry.

This prevents a second job. It does not prevent [a second run of one job](/guides/avoid-duplicate-side-effects/), which needs its own
protection.
