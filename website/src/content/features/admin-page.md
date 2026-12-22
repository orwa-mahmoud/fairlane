---
order: 1
topic: admin
label: Admin page
title: "An admin page for your background jobs"
description: "See waiting, running and failed Python jobs in the browser and repair them. One command starts the page behind a user name and a password."
answer: "Set a password in FAIRLANE_UI_PASSWORD and run fairlane ui. It shows jobs, schedules and workers from your own database, and lets you retry, cancel and resolve jobs."
---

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
| `--host` | The address to listen on, `127.0.0.1` if you leave it out |
| `--port` | The port, `8000` if you leave it out |
| `--hide-data` | Never send what a job was given or what it returned |

The page needs the tables, so run `fairlane migrate` first. It does not need a running worker.

## What can I do there?

| Part | You see | You can |
| --- | --- | --- |
| Jobs | How many are waiting, running, failed or uncertain, and a list to search by id, kind, tenant and owner | Retry, cancel and resolve |
| One job | Its [progress](/features/progress/), its history, why it waits, and its error | Open its data |
| Schedules | The rule, the time zone and the next run | Pause, resume and delete |
| Workers | Which are alive and how busy they are | |
| Clean-up | How much finished work is old enough to delete | Delete it |

Each action is stored in the [history of the job](/features/job-history/) with the name of the person who did it.

## On a server or in a container

Listen on every address, so that the page can be reached from outside:

```sh
fairlane ui --host 0.0.0.0 --port 8000
```

The password travels with each request. Put a proxy with HTTPS in front of the page, as for any other login.

The page is a process of its own. Stopping it stops no job, and it uses the database only while someone looks.

## Who may log in?

One person, or everyone who shares that password. This user may do everything. For users with different rights,
[mount the page in your own app](/features/admin-page-in-your-app/), where your login decides.
