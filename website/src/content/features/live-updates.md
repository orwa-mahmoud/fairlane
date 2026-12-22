---
order: 5
topic: admin
label: Live updates
title: "Live updates for a background job page"
description: "Let the Fairlane admin page update itself with server-sent events, by asking every few seconds, or not at all. One setting, and no message broker."
answer: "Set live= where you mount the page: poll asks every few seconds and is the default, sse lets the server tell the page within about a second, and off leaves it to the user."
---

## One setting

```python
from fairlane.ui import Live, fairlane_ui

app.mount("/admin/jobs", fairlane_ui(client, guard=guard, live=Live.SSE))
```

For the page [on its own](/features/admin-page/) it is `fairlane ui --live sse`.

| Setting | How the page learns of a change | Choose it when |
| --- | --- | --- |
| `poll` | It asks again: often while jobs run, seldom while none do | You want no setup. It works behind every proxy |
| `sse` | The server tells it, within about a second | People watch the page, and your proxy lets a response stay open |
| `off` | Somebody presses the reload button, or your code does | You have [a live connection of your own](/features/own-live-connection/) |

A page in a hidden browser tab asks nothing and keeps no connection. It catches up when someone looks at it again.

## What does it cost?

With `sse` each process of your web server looks at the database once a second while at least one page is open. A hundred open pages cost
the same as one, and none of them holds a database connection.

With `poll` each open page sends its own questions.

## What does the server send?

Only that something changed. The page then loads its list through the normal API, so your
[guard](/features/admin-page-in-your-app/#what-does-the-guard-decide) decides about everything that it shows. Many changes at once cause
one reload.

A stream ends after about 30 minutes and the page opens a new one, so a user who has lost access loses the updates too.

## What if the stream breaks?

The page asks every few seconds, as with `poll`, until the stream is back. The first message of a new stream makes it load its list, so
nothing that happened in between is missed.

## Behind a proxy

The server sends a sign of life every 25 seconds, so a proxy does not close a quiet stream. nginx is told not to hold messages back.

A web server that stops waits for its open responses. Give it a limit, for example `uvicorn app:app --timeout-graceful-shutdown 5`.
