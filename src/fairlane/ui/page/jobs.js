/** The list of jobs: counts that filter, search fields and the table. */

import { ago, at, duration, number } from "./format.js";
import { html } from "./html.js";
import { GROUPS, badge, capital, sign } from "./states.js";

/** @typedef {import("./api.js").Job} Job */
/** @typedef {import("./fairlane-ui.js").View} View */

/** @param {View} view */
export const jobsView = (view) => html`
  ${counts(view)} ${filters(view)}
  <div class="split ${view.job ? "opened" : ""}">
    <div class="list">${table(view)}</div>
    ${view.job && view.detail}
  </div>
`;

/** @param {View} view */
const counts = ({ counts, countsStopAt, filters }) => html`
  <div class="counts" role="group" aria-label="Show jobs in these states">
    ${GROUPS.map(
      ({ name, states }) => html`
        <fieldset>
          <legend>${name}</legend>
          ${states.map((state) => {
            const jobs = counts?.[state];
            const more = jobs !== undefined && jobs >= countsStopAt ? "+" : "";
            return html`
              <button
                type="button"
                class="count ${state} ${jobs ? "" : "none"}"
                data-do="toggleState"
                data-state="${state}"
                aria-pressed="${String(filters.states.includes(state))}"
              >
                <span class="amount">${jobs === undefined ? "–" : number(jobs) + more}</span>
                <span class="name">${sign(state)}${capital(state)}</span>
              </button>
            `;
          })}
        </fieldset>
      `,
    )}
  </div>
`;

/** @param {View} view */
const filters = ({ filters, shows, filtered }) => html`
  <form class="filters" role="search" data-submit="search">
    ${field("job", "Job id", filters.job)} ${field("kind", "Kind", filters.kind)}
    ${shows.tenant && field("tenant", "Tenant", filters.tenant)}
    ${shows.owner && field("owner", "Owner", filters.owner)}
    ${filtered &&
    html`<button type="button" class="quiet" data-do="clearFilters">Clear filters</button>`}
  </form>
`;

/** @param {string} name @param {string} label @param {string} value */
const field = (name, label, value) => html`
  <label>
    <span>${label}</span>
    <input
      type="search"
      name="${name}"
      value="${value}"
      maxlength="100"
      autocomplete="off"
      autocapitalize="off"
      spellcheck="false"
    />
  </label>
`;

/** @param {View} view */
function table(view) {
  const { jobs, shows, filtered, more, loading } = view;
  if (jobs === undefined) return html`<p class="empty">${loading ? "Loading jobs…" : ""}</p>`;
  if (jobs.length === 0) {
    return html`
      <p class="empty">
        ${filtered
          ? "No job fits these filters. Clear them to see all jobs."
          : "No jobs yet. They appear here as soon as your app submits one."}
      </p>
    `;
  }
  return html`
    <table class="jobs">
      <thead>
        <tr>
          <th scope="col">State</th>
          <th scope="col">Job</th>
          ${shows.tenant && html`<th scope="col">Tenant</th>`}
          ${shows.owner && html`<th scope="col">Owner</th>`}
          <th scope="col" class="end">Attempts</th>
          <th scope="col" class="end">When</th>
        </tr>
      </thead>
      <tbody>
        ${jobs.map((job) => row(job, view))}
      </tbody>
    </table>
    ${more &&
    html`<button type="button" class="more" data-do="loadMore">Show older jobs</button>`}
  `;
}

/** @param {Job} job @param {View} view */
const row = (job, { shows, job: open, now }) => html`
  <tr data-key="${job.id}" data-do="openJob" data-job="${job.id}" class="${job.state}">
    <td class="is-state">${badge(job.state)}</td>
    <td class="is-job">
      <button
        type="button"
        class="kind"
        aria-expanded="${String(open?.id === job.id)}"
        data-do="openJob"
        data-job="${job.id}"
      >
        ${job.kind}
      </button>
      ${note(job)}
    </td>
    ${shows.tenant && html`<td class="is-tenant">${job.tenant ?? html`<i>none</i>`}</td>`}
    ${shows.owner && html`<td class="is-owner">${job.owner ?? html`<i>none</i>`}</td>`}
    <td class="is-attempts end">${job.attempts} of ${job.attempt_limit}</td>
    <td class="is-when end">${when(job, now)}</td>
  </tr>
`;

/** What there is to say about the job now. @param {Job} job */
function note(job) {
  if (job.state === "running" && job.progress) return progress(job.progress);
  if (job.error && job.state !== "succeeded") return html`<span class="error">${job.error}</span>`;
  return html`<code>${job.id.slice(0, 8)}</code>`;
}

/** @param {{ percent: number | null, text: string | null }} progress */
export const progress = ({ percent, text }) => html`
  <span class="progress">
    ${percent !== null &&
    html`<progress max="100" value="${percent}" aria-label="Progress"></progress>
      <span class="percent">${percent}%</span>`}
    ${text && html`<span class="step">${text}</span>`}
  </span>
`;

/** The one time that matters in this state. @param {Job} job @param {number} now */
export function when(job, now) {
  const since = (/** @type {string} */ time) =>
    duration(Math.floor((now - Date.parse(time)) / 1000) * 1000);
  switch (job.state) {
    case "scheduled":
      return at(job.due_at, html`starts ${ago(job.due_at, now)}`);
    case "waiting":
      return at(job.due_at, html`for ${since(job.due_at)}`);
    case "running": {
      const started = job.started_at ?? job.due_at;
      return at(started, html`for ${since(started)}`);
    }
    case "retrying":
      return at(job.due_at, html`again ${ago(job.due_at, now)}`);
    default:
      return at(job.finished_at ?? job.due_at, ago(job.finished_at ?? job.due_at, now));
  }
}
