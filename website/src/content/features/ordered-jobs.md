---
order: 6
topic: capacity
label: Jobs in order
title: "Run background jobs in order for each customer"
description: "Process events of one order or account strictly one after another while everything else runs in parallel, including during retries and failures."
answer: "Give jobs that belong together the same ordering_key. They run one at a time in the order they were submitted, and jobs with other keys run in parallel."
---

## The problem

`order.paid` and `order.shipped` are queued a moment apart. Two workers take one each, and the customer reads that the parcel has left before
the payment has arrived. One single worker would keep the order and make everything slow.

## One key, one line

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Event:
    order: int
    name: str


@jobs.job("notify", Event)
async def notify(context: JobContext, event: Event) -> None: ...


for name in ("paid", "shipped"):
    await client.enqueue(
        notify, Event(order=7, name=name), tenant="shop", ordering_key="order-7"
    )
```

Jobs of the same tenant with the same key never overlap. Choose the smallest thing that needs order: one order rather than one customer, and one
customer rather than everybody.

## When a job in the line fails

| The first job | The next one |
| --- | --- |
| Is retried | Waits, because a retry keeps its place |
| Fails for good, or is cancelled | Goes ahead |
| Is `uncertain` | Waits until [someone resolves it](/features/uncertain-jobs/#say-what-happened) |

If a later step must not run after a failure, check for that in its handler.

## Order and transactions

The place in the line is given when you submit. Inside your own transaction, a submission with a key holds a lock until you commit, and others
with that key wait for it. Keep such transactions short.

A job with a `due_at` joins the line when it becomes due.
