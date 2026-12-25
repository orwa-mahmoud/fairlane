---
order: 1
topic: tasks
label: "Send emails"
title: "Send emails in the background without duplicates"
description: "Send transactional email from a Python background job. Return the page at once, retry when the mail server is down and avoid sending a message twice."
answer: "Queue the email in the same transaction as the change it reports, and send it in a step with repeatable=False. A lost connection then leads to a question and not to a second email."
---

## Out of the request

A mail server can take seconds and be down for minutes. In a job that delays nobody, and a failed attempt is repeated.

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry, Lane
from fairlane.errors import EffectNotAppliedError

jobs = JobRegistry()


@dataclass
class Confirmation:
    order: int
    address: str


@jobs.job(
    "confirm-order",
    Confirmation,
    lane=Lane.INTERACTIVE,
    max_attempts=6,
    timeout_seconds=60,
)
async def confirm_order(context: JobContext, payload: Confirmation) -> None:
    message = f"Thank you for order {payload.order}."

    async def send() -> None:
        try:
            await mail.send(payload.address, message)
        except ConnectionRefusedError as error:
            raise EffectNotAppliedError("the mail server refused the connection") from error

    await context.step("send", send, repeatable=False)
```

`mail` stands for your own mail client.

## Why two kinds of failure

- **The connection was refused.** Nothing was sent. `EffectNotAppliedError` says so, and the job is retried.
- **The connection broke after the message.** Nobody knows. The job becomes `uncertain`, and
  [someone looks at the mail server's log](/features/uncertain-jobs/#say-what-happened).

If your mail service has an API that accepts an idempotency key, send `context.operation_key("send")` instead and leave out `repeatable=False`. A repeat is
then harmless.

## Thousands at once

A newsletter is one job for each recipient and not one job with a loop. Each address then fails and retries alone. Give it `STANDARD`, and
[keep room for the lane](/features/priority-lanes/) of password resets with `FAIRLANE_LANES=interactive:10-50`, so that they pass it. Then
[limit the tenant](/features/tenant-limits/) to what your provider allows.

## Keep addresses out of sight

Payloads are readable JSON in your database. Commands show them only with `--content`. If you would rather not store the address, pass the user's id and load it
in the handler.
