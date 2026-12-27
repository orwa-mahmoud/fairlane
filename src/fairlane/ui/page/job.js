/** One job: what it is, why it waits, what can be done, its data and its history. */

import { at, duration } from "./format.js";
import { html } from "./html.js";
import { progress, when } from "./jobs.js";
import { badge, capital, standing } from "./states.js";

/** @typedef {import("./api.js").Job} Job */
/** @typedef {import("./fairlane-ui.js").View} View */

/** @param {View} view */
export function jobView({ job, history, explanation, content, actions, now, message, link }) {
  if (!job) return null;
  return html`
    <section class="detail" data-key="${job.id}" aria-label="Job ${job.kind}" tabindex="-1">
      ${heading(
        job.kind,
        html`${badge(job)} ${when(job, now)} ${link && copy("Copy link", link)}`,
        message,
      )}
      ${job.progress && html`<div class="big-progress ${standing(job)}">${progress(job.progress)}</div>`}
      ${job.error && html`<p class="error ${job.state}">${job.error}</p>`}
      ${job.error_hidden && html`<p class="error ${job.state}">Hidden</p>`}
      ${explanation && html`<p class="explains">${explanation.summary}</p>`}
      ${buttons(job, actions)} ${course(job)}
      <dl>
        ${fact("Error code", job.error_code && html`<code>${job.error_code}</code>`)}
        ${fact("Id", html`<code>${job.id}</code> ${copy("Copy id", job.id)}`)}
        ${fact("Tenant", job.tenant)} ${fact("Owner", job.owner)} ${fact("Lane", job.lane)}
        ${fact("Priority", job.priority)}
        ${fact("Attempts", `${job.attempts} of ${job.attempt_limit}`)} ${fact("Worker", job.worker)}
        ${fact("Order", job.ordering_key && html`<code>${job.ordering_key}</code>`)}
        ${fact("Repeat key", job.idempotency_key && html`<code>${job.idempotency_key}</code>`)}
        ${fact("Trace", job.correlation_id && html`<code>${job.correlation_id}</code>`)}
        ${moment("Submitted", job.created_at)} ${moment("Due", job.due_at)}
        ${moment("Started", job.started_at)} ${moment("Ended", job.finished_at)}
      </dl>
      ${actions.includes("view_data") && data(job, content)}
      <h3>History</h3>
      ${timeline(history, now)}
    </section>
  `;
}

/**
 * How long an ended job waited and ran, side by side. After a second attempt the job alone does
 * not tell this, and its history does.
 * @param {Job} job
 */
function course(job) {
  if (!job.started_at || !job.finished_at || job.attempts !== 1) return null;
  const started = Date.parse(job.started_at);
  const waited = Math.max(0, started - Date.parse(job.due_at));
  const ran = Math.max(0, Date.parse(job.finished_at) - started);
  const place = Math.min(98, Math.max(2, (waited / Math.max(1, waited + ran)) * 100));
  return html`
    <figure class="course">
      <svg viewBox="0 0 100 8" preserveAspectRatio="none" aria-hidden="true">
        <rect class="waited" width="${place - 0.5}" height="8" />
        <rect class="ran ${job.state}" x="${place + 0.5}" width="${99.5 - place}" height="8" />
      </svg>
      <figcaption>
        <span>Waited <b>${duration(waited)}</b></span>
        <span>Ran <b>${duration(ran)}</b></span>
      </figcaption>
    </figure>
  `;
}

/**
 * What is open, beside its list.
 * @param {string} name @param {unknown} line @param {string | undefined} message
 */
export const heading = (name, line, message) => html`
  <header>
    <div>
      <h2>${name}</h2>
      <p class="facts-line">${line}</p>
    </div>
    <button type="button" class="icon" data-do="close" aria-label="Close">
      <svg viewBox="0 0 16 16" aria-hidden="true"><path d="m4 4 8 8m0-8-8 8" /></svg>
    </button>
  </header>
  ${message && html`<p class="notice" role="status">${message}</p>`}
`;

/** Browsers let a page copy only where the connection is safe. @param {string} label @param {string} text */
const copy = (label, text) =>
  globalThis.navigator?.clipboard &&
  html`<button type="button" class="copy" data-do="copy" data-text="${text}">${label}</button>`;

/** Each action with its button and the states of a job in which it means something. */
const ACTIONS = /** @type {[string, string, string[]][]} */ ([
  ["resolve", "Resolve…", ["uncertain"]],
  ["retry", "Run again…", ["failed"]],
  ["run_now", "Run now…", ["scheduled", "retrying"]],
  ["cancel", "Cancel job…", ["scheduled", "waiting", "running", "retrying"]],
]);

/** @param {Job} job @param {string[]} allowed */
const buttons = (job, allowed) => {
  if (job.cancel_requested && job.state === "running" && !job.worker_lost_at) {
    return html`<p>
      The job was asked to stop. Its worker ends it as soon as the handler allows.
    </p>`;
  }
  const offered = ACTIONS.filter(
    ([action, , states]) => allowed.includes(action) && states.includes(job.state),
  );
  if (offered.length === 0) return null;
  return html`
    <div class="actions">
      ${offered.map(
        ([action, label]) => html`
          <button
            type="button"
            class="${action === "cancel" ? "" : "primary"}"
            data-do="ask"
            data-action="${action}"
          >
            ${label}
          </button>
        `,
      )}
    </div>
  `;
};

/** @param {string} name @param {unknown} value */
export const fact = (name, value) =>
  value !== null && value !== undefined && value !== ""
    ? html`<div>
        <dt>${name}</dt>
        <dd>${value}</dd>
      </div>`
    : null;

/** @param {string} name @param {string | null} time */
export const moment = (name, time) => fact(name, time && at(time, "exact"));

/** @param {Job} job @param {View["content"]} content */
function data(job, content) {
  if (!content) {
    return html`<button type="button" data-do="showContent">Show the job's data</button>`;
  }
  return html`
    <h3>Input</h3>
    <pre tabindex="0">${JSON.stringify(content.payload, null, 2)}</pre>
    ${
      job.state === "succeeded" &&
      html`<h3>Result</h3>
        <pre tabindex="0">${JSON.stringify(content.result, null, 2)}</pre>`
    }
    ${content.error_messages.map(
      ({ attempt, message }) =>
        html`<h3>Error message of attempt ${attempt}</h3>
          <pre tabindex="0">${message}</pre>`,
    )}
  `;
}

const EVENTS = /** @type {Record<string, string>} */ ({
  succeeded: "Succeeded",
  retrying: "Failed, tried again",
  failed: "Failed",
  uncertain: "Ended without a known outcome",
  cancelled: "Cancelled",
  released: "Given back by a stopping worker",
  lease_lost: "The worker disappeared",
  cancel_requested: "Asked to stop",
  retried: "Allowed to run again",
  resolved: "Resolved",
  run_by_hand: "Run by hand",
  run_now: "Told to run now",
});

/** @param {View["history"]} history @param {number} now */
function timeline(history, now) {
  if (history === undefined) return html`<p class="empty">Loading…</p>`;
  if (history.length === 0) return html`<p class="empty">Nothing has happened yet.</p>`;
  return html`
    <ol class="timeline">
      ${history.toReversed().map(
        (entry) => html`
          <li class="${entry.event}">
            <p>
              <strong>${EVENTS[entry.event] ?? capital(entry.event.replaceAll("_", " "))}</strong>
              ${at(entry.at, "ago", now)}
            </p>
            ${entry.note && html`<p class="note">${entry.note}</p>`}
            ${entry.note_hidden && html`<p class="note">Hidden</p>`}
            <p class="by">
              ${entry.actor}${
                entry.started_at &&
                html`, after ${duration(Date.parse(entry.at) - Date.parse(entry.started_at))}`
              }
            </p>
          </li>
        `,
      )}
    </ol>
  `;
}
