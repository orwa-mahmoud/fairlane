# fairlane-ui

The admin page of [Fairlane](https://fairlane.orwamahmoud.com/) as one web component. It lists jobs, schedules and workers, shows a job's progress and history, and lets an admin repair jobs, run a delayed one now and change when they run, as far as your guard allows.

It has no dependencies and works in React, Angular, Vue and plain HTML.

![An admin opens a failed job, reads that a file was not found, runs the job again and watches it succeed.](https://raw.githubusercontent.com/orwa-mahmoud/fairlane/main/.github/images/admin-page.gif)

```sh
npm install fairlane-ui
```

Mount the API in your Python application first, with a guard that uses your own login:

```python
app.mount("/admin/jobs", fairlane_ui(client, guard=guard))
```

Then place the element on a page of your own and give it that address.

## React

```jsx
import "fairlane-ui";

export const Jobs = () => <fairlane-ui api="/admin/jobs" />;
```

With TypeScript, add `import type {} from "fairlane-ui/react";`.

## Vue

```vue
<script setup>
import "fairlane-ui";
</script>

<template>
  <fairlane-ui api="/admin/jobs" />
</template>
```

Tell Vue that the tag is not one of your components, in `vite.config.js`:

```js
vue({ template: { compilerOptions: { isCustomElement: (tag) => tag === "fairlane-ui" } } });
```

## Angular

```ts
import { Component, CUSTOM_ELEMENTS_SCHEMA } from "@angular/core";
import "fairlane-ui";

@Component({
  selector: "app-jobs",
  schemas: [CUSTOM_ELEMENTS_SCHEMA],
  template: `<fairlane-ui api="/admin/jobs"></fairlane-ui>`,
})
export class Jobs {}
```

## Your login

A cookie of the same origin is sent as usual. For a cookie of an API on another origin, set `credentials="include"`.

When your login is a header, set the `headers` property to an object or to a function, which is called before every request:

| | |
| --- | --- |
| React 19 | `<fairlane-ui api="/admin/jobs" headers={() => ({ Authorization: token() })} />` |
| Vue | `<fairlane-ui api="/admin/jobs" :headers.prop="headers" />` |
| Angular | `<fairlane-ui api="/admin/jobs" [headers]="headers"></fairlane-ui>` |
| Plain JavaScript | `element.headers = () => ({ Authorization: token() })` |

## What it shows

| Attribute | |
| --- | --- |
| `api` | The address where the API is mounted. |
| `tenant` | Only the work of this tenant. |
| `owner` | Only the work that was started for this user, for a "my jobs" page. While this or `tenant` is an empty text, the page asks for nothing and says so. |
| `theme` | `light` or `dark`. Without it the page follows your app's `color-scheme`. |
| `address` | `off` keeps the filters and the open job out of your app's address. |
| `shortcuts` | The page's keys work everywhere on your page, not only while the focus is inside the element. |

`tenant` and `owner` set what the page shows. Your guard still decides about every request.

`element.reload()` loads the page's list again and keeps the filters and the open job.

The page keeps its filters and the open job in the address, in fields that start with `fl-`. A copied address opens the same view, and the Back button closes the open job. Your app's own path and fields stay as they are.

## Live updates

Your Python application chooses how an open page learns about changes. Every page also has a refresh button.

```python
from fairlane.ui import Live, fairlane_ui

app.mount("/admin/jobs", fairlane_ui(client, guard=guard, live=Live.SSE))
```

| `live` | |
| --- | --- |
| `Live.POLL` | The default. The page asks every 3 seconds while jobs run and every 15 seconds while none do. It works behind every proxy. |
| `Live.SSE` | The server tells the page within about a second. One look at the database each second serves all open pages of a server process. |
| `Live.OFF` | The page loads when somebody refreshes it, or when your code calls `element.reload()`. |

With `SSE`:

- A message says only that something changed. The page then loads its list as always, and your guard is asked.
- While the connection is down, the page polls. It loads again as soon as the connection is back.
- The lists of schedules and workers are asked for every 15 seconds.
- A stream ends after at most 30 minutes, and the page opens a new one, so your login is checked again.
- A server that stops waits for open connections. Give it a limit, for example `uvicorn --timeout-graceful-shutdown 5`.

A hidden tab asks nothing and holds no connection. It loads as soon as it is seen again.

## Colours and type

Set these custom properties on the element, or anywhere above it:

```css
fairlane-ui {
  --fairlane-font: "Inter", sans-serif;
  --fairlane-mono: "JetBrains Mono", monospace;
  --fairlane-background: #fff;
  --fairlane-text: #111;
  --fairlane-accent: #0a6848;
  --fairlane-on-accent: #fff;
  --fairlane-radius: 6px;
}
```

To show your own name or logo at the start of the page's head, put it into the element with `slot="brand"`:

```html
<fairlane-ui api="/admin"><strong slot="brand">Acme</strong></fairlane-ui>
```
