/** The lists of schedules and workers. */

import { at, nameOrNone, number } from "./format.js";
import { html } from "./html.js";
import { fact, heading, moment } from "./job.js";
import { inWords } from "./recurrence.js";
import { capital } from "./states.js";

/** @typedef {import("./api.js").Schedule} Schedule */
/** @typedef {import("./fairlane-ui.js").View} View */

/** @param {View} view */
export const schedulesView = (view) => html`
  <div class="split ${view.schedule ? "opened" : ""}">
    <div class="list">${schedulesTable(view)}</div>
    ${scheduleView(view)}
  </div>
`;

/** @param {View} view */
function schedulesTable({ schedules, schedule: open, shows, now }) {
  if (!schedules) return html`<p class="empty">Loading schedules…</p>`;
  if (schedules.length === 0) {
    return html`<p class="empty">
      No schedules. Your app adds one with <code>client.schedule</code>.
    </p>`;
  }
  return html`
    <table class="schedules">
      <thead>
        <tr>
          <th scope="col">Schedule</th>
          ${shows.tenant && html`<th scope="col">Tenant</th>`}
          ${shows.owner && html`<th scope="col">Owner</th>`}
          <th scope="col">Runs</th>
          <th scope="col" class="end">Next run</th>
        </tr>
      </thead>
      <tbody>
        ${schedules.map((schedule) => {
          const key = scheduleKey(schedule);
          return html`
            <tr data-key="${key}" data-do="openSchedule" data-schedule="${key}">
              <td class="is-job">
                <button
                  type="button"
                  class="kind"
                  aria-expanded="${String(open !== undefined && scheduleKey(open) === key)}"
                  data-do="openSchedule"
                  data-schedule="${key}"
                >
                  ${schedule.name}
                </button>
                <span>${schedule.kind}</span>
              </td>
              ${shows.tenant && html`<td class="is-tenant">${nameOrNone(schedule.tenant)}</td>`}
              ${shows.owner && html`<td class="is-owner">${nameOrNone(schedule.owner)}</td>`}
              <td>
                ${inWords(schedule.rule)} <span class="zone">${schedule.zone}</span>
                ${schedule.app_rule && html`<span class="tag">Changed</span>`}
                ${schedule.copy_of && html`<span class="tag">Added</span>`}
              </td>
              <td class="is-when end">${nextRun(schedule, now)}</td>
            </tr>
          `;
        })}
      </tbody>
    </table>
  `;
}

/** Tells a schedule from one with the same name of another tenant. @param {Schedule} schedule */
export const scheduleKey = ({ tenant, name }) => JSON.stringify([tenant, name]);

/** @param {Schedule} schedule @param {number} now */
const nextRun = ({ paused, next_run_at: next }, now) => {
  if (paused) return html`Paused`;
  return next === null ? html`Never` : at(next, "ago", now);
};

const MISSED = /** @type {Record<string, string>} */ ({
  latest: "One run for all of them",
  skip: "Skipped",
  all: "Each one runs",
});

/** What the app's code says, and the way back to it. @param {Schedule} schedule @param {string[]} actions */
const appTimes = ({ app_rule: rule, app_zone: zone }, actions) => html`
  ${inWords(rule ?? "")} <span class="zone">${zone}</span>
  ${
    actions.includes("change_schedule") &&
    html`<button type="button" class="copy" data-do="restore">Go back to them</button>`
  }
`;

/** @param {View} view */
function scheduleView({ schedule, actions, now, message }) {
  if (!schedule) return null;
  const { name, paused, next_run_at: next } = schedule;
  return html`
    <section
      class="detail"
      data-key="${scheduleKey(schedule)}"
      aria-label="Schedule ${name}"
      tabindex="-1"
    >
      ${heading(name, html`<span>${!paused && "Next run "}${nextRun(schedule, now)}</span>`, message)}
      <div class="actions">
        ${
          actions.includes("run_schedule") &&
          html`<button type="button" class="primary" data-do="ask" data-action="run_schedule">
            Run now…
          </button>`
        }
        ${
          actions.includes("change_schedule") &&
          html`<button type="button" data-do="ask" data-action="change_schedule">
            Change times…
          </button>`
        }
        ${
          actions.includes("add_schedule") &&
          html`<button type="button" data-do="ask" data-action="add_schedule">Add times…</button>`
        }
        ${
          actions.includes("pause_schedule") &&
          html`<button type="button" data-do="${paused ? "resume" : "pause"}">
            ${paused ? "Resume" : "Pause"}
          </button>`
        }
        ${
          actions.includes("delete_schedule") &&
          html`<button type="button" data-do="ask" data-action="delete_schedule">
            Delete schedule…
          </button>`
        }
      </div>
      <dl>
        ${fact("Job", schedule.kind)} ${fact("Tenant", schedule.tenant)}
        ${fact("Owner", schedule.owner)} ${fact("Runs", inWords(schedule.rule))}
        ${fact("Time zone", schedule.zone)} ${fact("Rule", html`<code>${schedule.rule}</code>`)}
        ${schedule.app_rule && fact("Your app's times", appTimes(schedule, actions))}
        ${fact("Added to", schedule.copy_of)} ${!paused && moment("Next run", next)}
        ${fact("Missed runs", MISSED[schedule.missed])}
      </dl>
    </section>
  `;
}

/** @param {View} view */
export const workersView = (view) => html`
  <div class="split"><div class="list">${workersTable(view)}</div></div>
`;

/** @param {View} view */
function workersTable({ workers, now }) {
  if (!workers) return html`<p class="empty">Loading workers…</p>`;
  if (workers.length === 0) {
    return html`<p class="empty">
      No worker is running, so no job can start. Start one with <code>fairlane worker</code>.
    </p>`;
  }
  return html`
    <table class="workers">
      <thead>
        <tr>
          <th scope="col">Worker</th>
          <th scope="col">Starts jobs</th>
          <th scope="col">In use</th>
          <th scope="col">Lanes</th>
          <th scope="col" class="end">Last sign of life</th>
        </tr>
      </thead>
      <tbody>
        ${workers.map(
          (worker) => html`
            <tr data-key="${worker.name}">
              <td class="is-job">
                <strong>${worker.name}</strong>
                <span class="health ${worker.health}">${capital(worker.health)}</span>
              </td>
              <td>${MODES[worker.mode]}</td>
              <td>${inUse(worker)}</td>
              <td>
                <ul class="lanes">
                  ${worker.lanes.map((lane) => laneLoad(lane, worker))}
                </ul>
              </td>
              <td class="end">${at(worker.seen_at, "ago", now)}</td>
            </tr>
          `,
        )}
      </tbody>
    </table>
  `;
}

const MODES = { fifo: "First in, first out", weighted: "By CPU and memory" };

/** @typedef {import("./api.js").Worker} Worker */
/** @typedef {import("./api.js").Amounts} Amounts */

/** What the mode counts, and the calculation jobs when they have a maximum. @param {Worker} worker */
function inUse({ mode, running, used, usable, compute, memory_in_use: memory }) {
  const most = compute.most && share(compute.most, usable);
  if (mode === "fifo") {
    return html`
      ${load("Jobs", "jobs", number, used.tasks, usable.tasks)}
      ${
        compute.most &&
        html`<span class="aside">
          Calculation jobs: ${compute.used.tasks} of ${compute.most.tasks}
        </span>`
      }
    `;
  }
  return html`
    <span class="loads">
      ${load("CPU", "cores", cores, used.cpu_millicores, usable.cpu_millicores)}
      ${load("Memory", "GB", gigabytes, used.memory_mib, usable.memory_mib)}
    </span>
    <span class="aside">
      ${number(running)} ${running === 1 ? "job" : "jobs"}${
        most !== null && html`, calculation jobs use ${share(compute.used, usable)}% of ${most}%`
      }
    </span>
    ${
      memory &&
      html`<span class="aside ${memory.paused ? "full" : ""}">${reallyInUse(memory)}</span>`
    }
  `;
}

/** The memory of the server itself. @param {NonNullable<Worker["memory_in_use"]>} memory */
function reallyInUse({ used_mib: used, total_mib: total, pause_above: limit, paused }) {
  if (used === null) return "Starts nothing new: the memory in use cannot be read";
  const amount = `${gigabytes(used)} of ${gigabytes(total)} GB of the server's memory in use`;
  return paused
    ? `Starts nothing new: ${amount}, and the limit is ${limit}%`
    : `${amount}, limit ${limit}%`;
}

/** A lane with its numbers, as they are in the settings. @param {Worker["lanes"][number]} lane @param {Worker} worker */
function laneLoad({ name, used, kept, most }, { mode, usable }) {
  const written = (/** @type {Amounts} */ amount) =>
    mode === "fifo" ? number(amount.tasks ?? 0) : `${share(amount, usable)}%`;
  const keeps = share(kept, usable) > 0;
  const limit = most === null || share(most, usable) > 100 ? usable : most;
  const full = most !== null && share(used, limit) >= 100;
  return html`
    <li>
      <span>${name}</span>
      ${
        (keeps || most) &&
        html`<span class="aside ${full ? "full" : ""}">
          ${written(used)} of ${written(limit)}${keeps && html`, keeps ${written(kept)}`}
        </span>`
      }
    </li>
  `;
}

/** The percent of the scarcer resource. @param {Amounts} amount @param {Amounts} whole */
const share = (amount, whole) =>
  Math.round(
    100 *
      Math.max(
        ...Object.entries(whole).map(([name, all]) =>
          all > 0 ? (amount[/** @type {keyof Amounts} */ (name)] ?? 0) / all : 0,
        ),
      ),
  );

/** @param {number} millicores */
const cores = (millicores) => number(Math.round(millicores / 100) / 10);
/** @param {number} mib */
const gigabytes = (mib) => number(Math.round((mib / 1024) * 10) / 10);

/**
 * @param {string} name @param {string} unit @param {(amount: number) => string} written
 * @param {number | undefined} used @param {number | undefined} usable
 */
const load = (name, unit, written, used = 0, usable = 0) => html`
  <span class="load">
    <progress max="${usable}" value="${used}" aria-label="${name} in use"></progress>
    <span>${written(used)} of ${written(usable)} ${unit}</span>
  </span>
`;
