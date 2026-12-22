---
order: 1
topic: safety
label: Uncertain jobs
title: "Uncertain jobs: no blind second try"
description: "A worker died while it sent an email or a payment, and nobody knows whether it happened. Fairlane marks the job uncertain and waits for a person's answer."
answer: "Run the action as a step with repeatable=False. If it is interrupted, the job becomes uncertain and is not run again until somebody says what happened."
elsewhere: "A state of this kind was not found in the documentation of the ten queues in the comparison. The closest is PgQueuer, which can hold failed jobs until somebody looks at them."
---

## Mark the step

Running a job again is right for reading a file. It is wrong for a letter that may already have left.

```python
from dataclasses import dataclass

from fairlane import JobContext, JobRegistry

jobs = JobRegistry()


@dataclass
class Message:
    text: str


@jobs.job("post-letter", Message)
async def post_letter(context: JobContext, message: Message) -> None:
    await context.step(
        "send", lambda: mail.send(message.text), repeatable=False
    )
```

`mail` stands for your own mail client. Fairlane records the step before it acts:

| The step | The job |
| --- | --- |
| Ends | Goes on. Later attempts skip the step |
| Raises `EffectNotAppliedError` | Is retried, because you know that nothing happened |
| Is ended by another error, a timeout or a crash | Becomes `uncertain` |

## What you see

```text
state  uncertain
error  Outcome unknown during step 'send'. ConnectionResetError
```

An uncertain job uses no slot, and cleaning up never deletes it. Later jobs with the same
[ordering key](/features/ordered-jobs/) wait for it.

## Say what happened

First make sure that the worker is gone, because a paused process could still act. Then check the other system and answer:

```sh
fairlane resolve JOB_ID continue --tenant acme --generation 1 --actor orla --reason "found in the sent folder"
```

| Answer | Use it when |
| --- | --- |
| `continue` | It happened. The job goes on and skips the step |
| `repeat` | It did not happen. The job runs again, with the step |
| `succeeded` | Everything the job had to do is done |
| `failed` | It will not be done |

The same from Python:

```python
from fairlane import Resolution

job = await client.get(job_id, tenant="acme")
await client.resolve(
    job, Resolution.CONTINUE, actor="orla", reason="found in the sent folder"
)
```

The [history](/features/job-history/) keeps who answered and why.

## What it cannot do

Fairlane cannot look into another system or undo what happened there. If that system accepts an idempotency key, you need no
person at all: [send the same key in every attempt](/guides/avoid-duplicate-side-effects/#when-the-service-accepts-a-key).
