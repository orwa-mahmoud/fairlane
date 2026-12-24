---
order: 2
topic: capacity
label: Lanes and priorities
title: "Priority queues in Python that do not starve anyone"
description: "Name a lane for each kind of work, keep room free for the urgent ones and set a most for the slow ones. When to use a lane, and when a priority."
answer: "Use a lane for the kind of work and a priority for the order of jobs. A lane can have room that is always free for it and a most that it may use. Waiting jobs move up over time, so low priority never means never."
elsewhere: "Separate queues or separate workers for urgent work are common. Room that one shared worker keeps free for urgent work was not found in the documentation of the ten queues in the comparison."
---

## Two different questions

"Someone is watching a spinner" is about the kind of work. "This export before that one" is about order. One number cannot answer both
well, and a queue with only numbers soon has everything at the highest.

## Lanes for the kind of work

Name your lanes, and say what each one gets:

```ini
FAIRLANE_JOBS_AT_ONCE=60
FAIRLANE_LANES=replies:10-60,emails,reports:0-20
```

```python
@jobs.job("reply", Question, lane="replies")
async def reply(context: JobContext, question: Question) -> str: ...


@jobs.job("report", Report, lane="reports")
async def report(context: JobContext, report: Report) -> None: ...
```

- 10 places are always free for replies, so reports can never take the last one.
- At most 20 reports run at once.
- Emails have no numbers and share what is free.

The first number is what is always kept free, and the second is the most. `interactive`, `standard` and `heavy` are there without naming
them, and a job without a lane goes to `standard`. Nothing is kept for a lane unless you ask for it. Kept room stays free while its lane
has no work, because a running job is never stopped to give it back.

More for one lane:

| `FAIRLANE_LANES` | What happens on a worker of 60 |
| --- | --- |
| `replies:60-60` | It runs replies only |
| `heavy:0-0` | It never runs heavy jobs |
| `platform:2-10` | Your own jobs without a tenant always have 2 places |

With [CPU and memory](/features/resource-budgets/) the numbers are percents, such as `replies:20%-100%`, and lanes also have an order:
those you name first go first. The guide has [all examples](/docs/workers/#lanes).

## Priority for the order

```python
await client.enqueue(report, Report(2026), tenant="acme", priority=10)
```

A higher number goes first. A worker that counts jobs compares all waiting jobs. With CPU and memory it compares the jobs of one tenant in
one lane, so no tenant can get to the front by asking for the highest number.

## Why nothing starves

Waiting raises a job's rank step by step, by default one step for every five seconds. An old job with a low priority passes a new one with a
high priority in the end. [How the next job is chosen](/features/choosing-the-next-job/) shows all rules together.
