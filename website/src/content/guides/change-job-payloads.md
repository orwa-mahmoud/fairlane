---
order: 2
topic: production
label: "Change a payload"
title: "Change a job's payload without breaking queued jobs"
description: "Deploy a new version of a background job while old jobs are still waiting. Register both versions, move the callers and remove the old one safely."
answer: "Register the new shape with version=2 beside the old one. Waiting jobs of version 1 go on with their own handler, and a worker never takes a version it does not know."
---

## The problem

Jobs outlive deployments. You rename a field, deploy, and the thousand jobs that were queued yesterday no longer match the code.

## Two versions side by side

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Invoice:
    number: int


@dataclass
class InvoiceInCurrency:
    number: int
    currency: str


async def send(number: int, currency: str) -> None: ...


@jobs.job("send-invoice", Invoice)
async def send_invoice(context: JobContext, invoice: Invoice) -> None:
    await send(invoice.number, "EUR")


@jobs.job("send-invoice", InvoiceInCurrency, version=2)
async def send_invoice_in_currency(context: JobContext, invoice: InvoiceInCurrency) -> None:
    await send(invoice.number, invoice.currency)


await client.enqueue(send_invoice_in_currency, InvoiceInCurrency(7, "USD"), tenant="shop")
```

## In which order to deploy

1. Deploy workers that know both versions.
2. Deploy the callers that submit version 2.
3. Remove version 1 when no job of it is waiting or scheduled.

If you get the order wrong, nothing breaks. A job whose version no worker knows stays in the queue, and `fairlane explain` gives the reason `no_handler`. It runs as soon as
a worker with that version starts.

## Do you need a new version?

Change the version when old payloads no longer fit the new class. A change inside the handler needs none, and neither does a new field with a default value.

Two things to know about a new field with a default value:

- **Deploy the workers first.** A worker with the old class does not know the field, and a job that has it fails there for good.
- **A repeated request can be refused.** With the same idempotency key, a request from before the deployment and one from after it have
  different payloads, so the second raises `IdempotencyConflictError`. The error names the first job.

Schedules hold a payload too. Call `client.schedule` with the new handler to change them.
