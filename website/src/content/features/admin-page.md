---
order: 1
topic: admin
label: Admin page
title: "An admin page for your background jobs"
description: "See waiting, running and failed Python jobs in the browser and repair them. One command starts the page behind a user name and a password."
answer: "Set a password in FAIRLANE_UI_PASSWORD and run fairlane ui. It shows jobs, schedules and workers from your own database, and lets you retry, cancel and resolve jobs, one or thousands together."
---

![The admin page with 35 failed jobs. Above the list it says why they failed: 20 with FileNotFoundError, 11 with TimeoutError and 4 with a damaged page. Two jobs are chosen, and a button runs them again.](../../images/admin-page.png)

## Start it

```sh
pip install 'fairlane[ui]'
export FAIRLANE_DATABASE_URL=sqlite:///jobs.sqlite3
export FAIRLANE_UI_PASSWORD='a long password of yours'
fairlane ui
```

Open `http://127.0.0.1:8000/` and log in as `admin`. Without a password the command does not start.

| Setting | What it does |
| --- | --- |
| `FAIRLANE_UI_PASSWORD` | The password. It has no default |
| `FAIRLANE_UI_USER` | The name to log in with, `admin` if you leave it out |
| `FAIRLANE_UI_DISABLED` | Actions that nobody may take, with commas between them. See [what to switch off](#can-i-switch-parts-of-it-off) |
| `--host` | The address to listen on, `127.0.0.1` if you leave it out |
| `--port` | The port, `8000` if you leave it out |
| `--hide-data` | Never send what a job was given, what it returned or the [kept messages](/docs/jobs/#retries) of its errors. The text of a `JobFailedError` and of the progress stays visible |
| `--live` | How an open page learns of changes: `poll`, [`sse` or `off`](/features/live-updates/). It is `poll` if you leave it out |

The page needs the tables, so run `fairlane migrate` first. It does not need a running worker.

## What can I do there?

| Part | You see | You can |
| --- | --- | --- |
| Jobs | How many are waiting, running, failed or uncertain, what ended in the last hour, and a list to search by id, kind, error, tenant, owner and time | Retry and cancel, one or many |
| One job | Its [progress](/features/progress/), its history, why it waits, and its error | Retry, cancel or resolve it, and open its data |
| Schedules | When each one runs, its time zone and the next run | Change its times, add more, run it once, pause, resume and delete |
| Workers | Which are alive and how busy they are | |
| Clean-up | How much finished work is old enough to delete | Delete it |

Each action is stored in the [history of the job](/features/job-history/) with the name of the person who did it.

## Find the jobs you look for

- **By time.** Press **Submitted** and choose a period, such as the last hour, today or the last 7 days, or give a from and a to. The
  counts and the reasons for failures are about the same time as the list.
- **In your order.** Click a heading to order the whole list by it, not only the jobs on the screen. A second click turns the order round,
  and a third one brings back the newest first.
- **Page by page.** The pages stay in sight at the bottom, with the number of jobs and a choice of 25 to 200 a page.

## Repair many jobs at once

A mail server was down for an hour and 3,000 jobs failed? Press **Failed**. The page puts the newest 500 failed jobs together by the
reason why they failed. Choose the reason, choose the whole list, and press **Run again**.

The page works through the list and says how each part ended: which jobs run again, and which were left alone because they have changed in
the meantime. You can stop at any time. If the server fails half way, **Go on** continues with the next job.

## Run a job once

Press **Run a job…** above the list, choose one of your [schedules](/features/schedules/), for example `clean-files`, and press **Run now**. The job runs once with the
input that your app gave it. The schedule goes on as before, and the history of the job says who ran it.

## Change when a job runs

![Adding times to the schedule clean-files: every day at 14:00 in UTC, with its next three runs. The list behind shows clean-files every 15 minutes, a line added at 13:00, and a daily report from Monday to Friday.](../../images/admin-schedules.png)

Open a schedule and press **Change times…**. Choose every few minutes or hours, a time of the day, days of the week, a day of the month, or
write a cron rule. The next three runs are shown before you save.

- **Your times stay.** They are in force when your app starts again with its own. The page shows both, and **Go back to them** returns to
  your app's times.
- **More times for one job.** **Add times…** gives a job a second line, such as one at 13:00 and one at 14:00. Both get the same input.
  When your app changes the input, both get the new one.
- **Only what your app has registered.** You choose from its schedules. Nobody can type the name of a job or its input.

One job cannot have the same times twice.

## Can I switch parts of it off?

Yes. Name the actions that nobody may take:

```sh
export FAIRLANE_UI_DISABLED=change_schedule,add_schedule,run_schedule
```

The page then has no buttons for them and the API refuses them. The [list of actions](/features/admin-page-in-your-app/#which-actions-are-there) has
every name. In your own app the same setting is `disabled`, and your guard can decide for each user.

## Send a colleague what you see

The address holds the filters, the order, the page and the open job. A period such as today moves with the clock. Copy it, and your colleague sees the same after logging in.

## Use the keyboard

| Key | |
| --- | --- |
| `/` | Go to the search |
| `J` and `K`, or the arrows | Next and previous job |
| `Enter` | Open the job |
| `X` | Choose the job |
| `N` and `P` | Next and previous page |
| `Esc` | Close what is open |
| `R` | Reload |
| `?` | Show these keys |

## Does it stay fast with a million jobs?

Yes. It loads one page of jobs at a time, and the counts stop at 10,000 and then show `10,000+`. A longer list has pages for its newest
10,000 jobs, and an order is about those. Choose a time to reach the others.

A search for a kind or an error reads the queue itself. In a very long queue it stops after half a second, says how far it has looked, and
goes on when you ask.

## On a server or in a container

Listen on every address, so that the page can be reached from outside:

```sh
fairlane ui --host 0.0.0.0 --port 8000
```

The password travels with each request. Put a proxy with HTTPS in front of the page, as for any other login.
Let the proxy pass the browser's `Host` header on, in nginx with `proxy_set_header Host $http_host;`. The page compares it with the
address that a request comes from, and can refuse its own buttons otherwise.

The page is a process of its own. Stopping it stops no job, and it uses the database only while someone looks.

## Who may log in?

One person, or everyone who shares that password. This user may do everything. For users with different rights,
[mount the page in your own app](/features/admin-page-in-your-app/), where your login decides.
