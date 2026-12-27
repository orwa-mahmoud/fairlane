/** The list of jobs: counts that filter, search fields and the table. */

import { activityView } from "./activity.js";
import { at, nameOrNone, number } from "./format.js";
import { html } from "./html.js";
import { CHANGEABLE } from "./many.js";
import { heading, orderChoice, pager, searched } from "./pages.js";
import { GROUPS, badge, capital, sign, standing } from "./states.js";
import { timeFilter } from "./time.js";

/** @typedef {import("./api.js").Job} Job */
/** @typedef {import("./fairlane-ui.js").View} View */

/** @param {View} view */
export const jobsView = (view) => html`
  ${activityView(view.activity, view.countsStopAt)}
  <div class="finder">${counts(view)} ${filters(view)}</div>
  ${reasons(view)}
  <div class="split ${view.job ? "opened" : ""}">
    <div class="list" aria-busy="${String(view.filtering)}">
      ${table(view)} ${chosen(view)} ${pager(view)}
    </div>
    ${view.job && view.detail}
  </div>
`;

/** @param {View} view */
const counts = ({ counts, countsStopAt, filters }) => html`
  <div class="counts" role="group" aria-label="Show jobs in these states">
    <button
      type="button"
      class="count all"
      data-do="clearStates"
      aria-pressed="${String(filters.states.length === 0)}"
    >
      <span class="name">All</span>
    </button>
    ${GROUPS.map(
      ({ name, states }) => html`
        <fieldset aria-label="${name}">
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
                <span class="name">${sign(state)}${capital(state)}</span>
                <span class="amount">${jobs === undefined ? "–" : number(jobs) + more}</span>
              </button>
            `;
          })}
        </fieldset>
      `,
    )}
  </div>
`;

/** @param {View} view */
const filters = ({ filters, sort, shows, filtered, known, showsFilters }) => html`
  <form class="filters ${showsFilters ? "open" : ""}" role="search" data-submit="search">
    <div class="fields">
      <svg class="magnifier" viewBox="0 0 16 16" aria-hidden="true">
        <circle cx="7" cy="7" r="4.25" />
        <path d="m10.2 10.2 3.3 3.3" />
      </svg>
      ${field("kind", "Kind", filters.kind, known.kind)}
      ${field("error", "Error starts with", filters.error, known.error)}
      ${field("error_code", "Error code", filters.error_code, known.error_code)}
      ${shows.tenant && field("tenant", "Tenant", filters.tenant, known.tenant)}
      ${shows.owner && field("owner", "Owner", filters.owner, known.owner)}
      ${field("id", "Job id", filters.id)}
    </div>
    ${timeFilter({ filters })} ${orderChoice(sort)}
    <button
      type="button"
      class="show-filters"
      aria-expanded="${String(showsFilters)}"
      data-do="toggleFilters"
    >
      ${showsFilters ? "Fewer filters" : "Filter"}
    </button>
    ${
      filtered &&
      html`<button type="button" class="quiet" data-do="clearFilters">Clear filters</button>`
    }
  </form>
`;

/**
 * @param {string} name @param {string} label @param {string} value
 * @param {Set<string>} [known] What the page has seen so far, to choose from.
 */
const field = (name, label, value, known) => html`
  <label class="${value ? "used" : ""}">
    <span>${label}</span>
    <input
      type="search"
      name="${name}"
      value="${value}"
      placeholder="Any"
      maxlength="200"
      autocomplete="off"
      autocapitalize="off"
      spellcheck="false"
      ${known?.size ? html`list="known-${name}"` : ""}
    />
    ${
      known?.size
        ? html`<datalist id="known-${name}">
            ${[...known].sort((one, other) => one.localeCompare(other)).map((each) => html`<option value="${each}"></option>`)}
          </datalist>`
        : ""
    }
  </label>
`;

/** Which jobs fail for the same reason, so that they can be looked at and repaired together. */
const reasons = (/** @type {View} */ { reasons, filters }) => {
  if (!reasons || reasons.found.length < (filters.kind ? 2 : 1) || filters.error) return null;
  let title = reasons.looked_at === 1 ? "Why it failed" : "Why they failed";
  if (reasons.more) title = `Why the newest ${number(reasons.looked_at)} failed`;
  return html`
    <section class="reasons" aria-label="Reasons">
      <h2>${title}</h2>
      <ul>
        ${reasons.found.map(
          ({ kind, error, jobs, newest_at: newest }) => html`
            <li>
              <button type="button" data-do="showReason" data-kind="${kind}" data-error="${error}">
                <b>${number(jobs)}</b>
                <span class="of">${kind} <span class="error">${error}</span></span>
                ${at(newest, "ago")}
              </button>
            </li>
          `,
        )}
      </ul>
    </section>
  `;
};

/** What can be done with the chosen jobs. It stays in sight while the list is scrolled. */
const chosen = (/** @type {View} */ view) => {
  const { chosen, everything, may, jobs = [], total } = view;
  if (!everything && chosen.size === 0) return null;
  const picked = jobs.filter((job) => chosen.has(job.id));
  const fit = (/** @type {string} */ action) =>
    everything ? view.fits(action) : picked.some(({ state }) => CHANGEABLE[action].includes(state));
  const amount = (/** @type {string} */ action) =>
    everything
      ? ""
      : ` (${number(picked.filter(({ state }) => CHANGEABLE[action].includes(state)).length)})`;
  const offered = [
    ["retry", "Run again", "primary"],
    ["cancel", "Cancel", ""],
  ].filter(([action]) => may.includes(action) && fit(action));
  const all = total === undefined ? "All" : `All ${number(total)}`;
  const summary = everything
    ? `${all} jobs of this list are chosen.`
    : `${number(chosen.size)} chosen.`;
  return html`
    <div class="chosen" role="region" aria-label="Chosen jobs">
      <p role="status">${summary}</p>
      ${offered.map(
        ([action, label, look]) => html`
          <button type="button" class="${look}" data-do="askMany" data-action="${action}">
            ${label}${amount(action)}…
          </button>
        `,
      )}
      ${offered.length === 0 && html`<p class="hint">They can neither run again nor be cancelled.</p>`}
      ${
        !everything &&
        view.longer &&
        html`<button type="button" data-do="chooseEverything">Choose the whole list</button>`
      }
      <button type="button" class="quiet" data-do="chooseNone">Clear</button>
    </div>
  `;
};

/** @param {View} view */
function table(view) {
  const { jobs, shows, filtered, found, loading, may, chosen, everything, sort } = view;
  if (jobs === undefined) return html`<p class="empty">${loading ? "Loading jobs…" : ""}</p>`;
  if (jobs.length === 0 && found?.searched_to) {
    return html`<div class="empty">
      <p>Nothing found so far.</p>
      ${searched(found, sort)}
    </div>`;
  }
  if (jobs.length === 0) {
    return html`
      <p class="empty">
        ${
          filtered
            ? "No job fits these filters. Clear them to see all jobs."
            : "No jobs yet. They appear here as soon as your app submits one."
        }
      </p>
    `;
  }
  return html`
    <table class="jobs">
      <thead>
        <tr>
          ${
            may.length > 0 &&
            html`<th scope="col" class="is-choice">
              <label class="choice">
                <input
                  type="checkbox"
                  data-choose="all"
                  aria-label="Choose all jobs shown"
                  ${everything || jobs.every((job) => chosen.has(job.id)) ? "checked" : ""}
                />
              </label>
            </th>`
          }
          ${heading("state", "State", "is-state", sort)} ${heading("kind", "Job", "", sort)}
          ${shows.tenant && heading("tenant", "Tenant", "is-tenant", sort)}
          ${shows.owner && heading("owner", "Owner", "is-owner", sort)}
          ${heading("attempts", "Attempts", "is-attempts end", sort)}
          ${heading("submitted", "Submitted", "is-submitted end", sort)}
          ${heading("time", "When", "is-when end", sort)}
        </tr>
      </thead>
      <tbody>
        ${jobs.map((job) => row(job, view))}
      </tbody>
    </table>
  `;
}

/** @param {Job} job @param {View} view */
const row = (job, { shows, job: open, now, may, chosen, everything }) => html`
  <tr data-key="${job.id}" data-do="openJob" data-job="${job.id}" class="${standing(job)}">
    ${
      may.length > 0 &&
      html`<td class="is-choice">
        <label class="choice">
          <input
            type="checkbox"
            data-choose="${job.id}"
            aria-label="Choose ${job.kind} ${job.id.slice(0, 8)}"
            ${everything || chosen.has(job.id) ? "checked" : ""}
          />
        </label>
      </td>`
    }
    <td class="is-state">${badge(job)}</td>
    <td class="is-job">
      <div>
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
      </div>
    </td>
    ${shows.tenant && html`<td class="is-tenant">${nameOrNone(job.tenant)}</td>`}
    ${shows.owner && html`<td class="is-owner">${nameOrNone(job.owner)}</td>`}
    <td class="is-attempts end">${job.attempts} of ${job.attempt_limit}</td>
    <td class="is-submitted end">${at(job.created_at, "onClock", now)}</td>
    <td class="is-when end">${when(job, now)}</td>
  </tr>
`;

/** What there is to say about the job now. @param {Job} job */
function note(job) {
  if (job.state === "running" && job.progress) return progress(job.progress);
  if (job.error && job.state !== "succeeded") {
    // An error without a code of its own already begins with its code, the name of its class.
    const says = job.error_code && job.error.split(":")[0] !== job.error_code;
    const code = says && html`<code>${job.error_code}</code>`;
    const hidden = job.error_hidden && html`<span class="step">Hidden</span>`;
    return html`${code}
      <span class="error">${job.error}</span>
      ${hidden}`;
  }
  return html`<code>${job.id.slice(0, 8)}</code>`;
}

/** @param {{ percent: number | null, text: string | null, text_hidden?: boolean }} progress */
export const progress = ({ percent, text, text_hidden }) => html`
  <span class="progress">
    ${
      percent !== null &&
      html`<progress max="100" value="${percent}" aria-label="Progress"></progress>
        <span class="percent">${percent}%</span>`
    }
    ${text && html`<span class="step">${text}</span>`}
    ${text_hidden && html`<span class="step">Hidden</span>`}
  </span>
`;

/** The one time that matters in this state. @param {Job} job @param {number} now */
export function when(job, now) {
  if (job.worker_lost_at) return at(job.worker_lost_at, "ago", now);
  switch (job.state) {
    case "scheduled":
      return at(job.due_at, "starts", now);
    case "waiting":
      return at(job.due_at, "for", now);
    case "running":
      return at(job.started_at ?? job.due_at, "for", now);
    case "retrying":
      return at(job.due_at, "again", now);
    default:
      return at(job.finished_at ?? job.due_at, "ago", now);
  }
}
