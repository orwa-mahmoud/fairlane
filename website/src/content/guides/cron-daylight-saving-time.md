---
order: 4
topic: scheduling
label: "Cron and clock changes"
title: "Cron jobs and daylight saving time in Python"
description: "Twice a year a cron job at 02:30 runs twice or not at all. How to keep local times right, what happens on the days of the change, and how to preview it."
answer: "Give the schedule a time zone such as Europe/London and not a UTC offset. A fixed time then runs exactly once on the days when clocks change."
---

## What goes wrong

In spring the clock jumps from 02:00 to 03:00, so 02:30 does not exist. In autumn the hour from 02:00 to 03:00 comes twice. A naive scheduler skips the
job in spring and runs it twice in autumn. A schedule in UTC avoids both and is an hour off for half of the year.

## What Fairlane does

| The day | A job at 02:30 | A job every hour |
| --- | --- | --- |
| Clocks skip an hour | Runs once, at the change | Follows elapsed time |
| An hour comes twice | Runs once, the first time | Follows elapsed time |

The difference is the hour field. A number means a time on the wall. A `*` means every hour that passes.

## See it before it happens

```sh
fairlane schedules preview "30 2 * * *" Europe/Berlin
```

The command prints the coming runs in UTC. In Python you can start from any moment:

```python
from datetime import UTC, datetime

from fairlane import Recurrence, preview

runs = preview(
    Recurrence.parse("30 2 * * *", "Europe/Berlin"),
    after=datetime(2027, 3, 27, tzinfo=UTC),
    count=3,
)
```

## Time zone data

Governments change the rules for zones, so the data has to be kept up to date. Python
[reads it from the system](https://docs.python.org/3/library/zoneinfo.html#data-sources) on Linux and macOS. On Windows it is the `tzdata`
package, which is installed with Fairlane. Small container images often have none, so install `tzdata` there.

## A simple precaution

If the hour does not matter, choose one that no clock change touches, such as 05:30. [Read more about schedules](/features/schedules/).
