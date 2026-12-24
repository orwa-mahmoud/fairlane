---
order: 7
topic: reliability
label: "Handle failed jobs"
title: "Find and retry failed jobs without a dead letter queue"
description: "Failed jobs stay in the jobs table with their error and history. List them, repair the cause and give them new attempts from the command line or Python."
answer: "Run fairlane list --state failed to see them, fix the cause, then fairlane retry with the job's generation. No separate dead letter queue is needed, because a failed job never leaves the table."
---

## Where failed jobs go

Many queues move a message that failed too often into a second queue, and somebody has to watch and empty that. In Fairlane a failed job
stays where it was, with its error, its payload and the history of every attempt.

## Find them

```sh
fairlane list --state failed --tenant acme
fairlane show JOB_ID --tenant acme
```

`show` prints the error, the history and the `generation`. A text you gave to `JobFailedError` is shown as it is. Other exceptions
appear by type only, because their text may hold private data. The worker's log has the full error. To keep the messages in the history
as well, set [`FAIRLANE_KEEP_ERROR_MESSAGES=true`](/features/job-history/#what-stays-private).

## Give an error a code

A text changes, and a code stays:

```python
from fairlane.errors import JobFailedError

raise JobFailedError("the card ended in March", code="CARD_EXPIRED", retry=False)
```

```sh
fairlane list --state failed --error-code CARD_EXPIRED --tenant acme
```

Without a code of your own it is the name of the error's class, such as `ValueError`.
[Fairlane has codes of its own](/docs/jobs/#error-codes) for a time limit and a lost worker.

## Try again

```sh
fairlane retry JOB_ID --tenant acme --generation 3 --actor orla --reason "server repaired"
```

The generation proves that you act on what you saw. If a colleague was faster, the command is refused. The history records who retried it
and why.

## Many at once

```python
from fairlane import JobState

failed = [JobState.FAILED]
for job in await client.jobs(tenant="acme", states=failed, error_code="CARD_EXPIRED", limit=500):
    await client.retry(job, actor="orla", reason="server repaired")
```

One call lists up to 500 jobs, and 50 without `limit`. Repeat it until the list is empty, or let the
[admin page](/features/admin-page/#repair-many-jobs-at-once) work through a list of any length.

## Hear about them

Count failures from the [metrics](/features/metrics/), or let an observer call your own alarm.

Failed jobs are kept for 30 days when you [clean up](/features/retention/). Nothing is deleted before you ask for it.
