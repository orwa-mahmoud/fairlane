/** The questions that are asked before something changes. */

import { number } from "./format.js";
import { html } from "./html.js";

/** @typedef {import("./fairlane-ui.js").View} View */

const RESOLUTIONS = /** @type {const} */ ([
  ["succeeded", "It worked", "The work is complete. The job ends as succeeded."],
  ["failed", "It failed", "The work will not be completed. The job ends as failed."],
  ["repeat", "Run it again, with this step", "The step did not take effect."],
  ["continue", "Run it again, after this step", "The step did take effect and is skipped."],
]);

const PERIODS = /** @type {const} */ ([
  ["succeeded_days", "Succeeded jobs"],
  ["failed_days", "Failed and cancelled jobs"],
  ["history_days", "History"],
  ["key_days", "Idempotency keys"],
]);

/** @param {View} view */
export function dialogView({ question, busy }) {
  if (!question) return null;
  const {
    title,
    text,
    body,
    confirm,
    danger,
    back = "Go back",
  } = QUESTIONS[question.many ? "many" : question.action](question);
  return html`
    <form method="dialog" data-submit="answer" data-key="${question.action}">
      <h2 id="question">${title}</h2>
      ${text && html`<p>${text}</p>`} ${body}
      ${question.error && html`<p class="notice bad" role="alert">${question.error}</p>`}
      <footer>
        <button type="button" class="quiet" data-do="closeQuestion">${back}</button>
        ${
          confirm &&
          html`<button
            type="submit"
            class="${danger ? "danger" : "primary"}"
            ${busy ? "disabled" : ""}
          >
            ${confirm}
          </button>`
        }
      </footer>
    </form>
  `;
}

const reason = html`
  <label class="wide">
    <span>Reason, for the job's history (optional)</span>
    <input name="reason" maxlength="200" autocomplete="off" />
  </label>
`;

/** @param {number} amount */
const jobs = (amount) => (amount === 1 ? "1 job" : `${number(amount)} jobs`);

/** Many jobs: the question, how far it is, and how each one ended. */
const manyJobs = (/** @type {NonNullable<View["question"]>} */ { action, many, about = "" }) => {
  if (!many) throw new TypeError("Nothing was chosen.");
  if (many.running || many.finished || many.done > 0) return outcomeOfMany(action, many);
  const them = many.total === undefined ? "all these jobs" : jobs(many.total);
  return action === "retry"
    ? {
        title: `Run ${them} again?`,
        text: `${about} Each job gets new attempts and starts when it is its turn.`,
        body: reason,
        confirm: "Run them again",
      }
    : {
        title: `Cancel ${them}?`,
        text: `${about} Running jobs are asked to stop. The others will not run.`,
        body: reason,
        confirm: "Cancel them",
        danger: true,
      };
};

/** @param {string} action @param {import("./many.js").Many} many */
const outcomeOfMany = (action, { total, done, changed, refused, running, finished }) => {
  const outcome = action === "retry" ? "will run again" : "cancelled or asked to stop";
  const left = done - changed;
  const stopped = finished ? "Done" : "Stopped";
  return {
    title: running ? "Working…" : stopped,
    body: html`
      ${
        total !== undefined &&
        !finished &&
        html`<progress
          max="${total}"
          value="${Math.min(done, total)}"
          aria-label="Progress"
        ></progress>`
      }
      <p role="status">
        ${jobs(changed)} ${outcome}.
        ${!running && refused.size > 0 && `${jobs(left)} left as ${left === 1 ? "it is" : "they are"}:`}
      </p>
      ${
        !running &&
        refused.size > 0 &&
        html`<ul class="refused">
          ${[...refused].map(([why, amount]) => html`<li><b>${number(amount)}</b> ${why}</li>`)}
        </ul>`
      }
    `,
    confirm: !finished && !running && "Go on",
    back: running ? "Stop" : "Close",
  };
};

/** @type {[string, string][]} */
const KEYS = [
  ["/", "Go to the search"],
  ["J or ↓", "Next job"],
  ["K or ↑", "Previous job"],
  ["Enter", "Open the job"],
  ["X", "Choose the job"],
  ["N", "Next page"],
  ["P", "Previous page"],
  ["Esc", "Close what is open"],
  ["R", "Reload"],
  ["?", "Show these keys"],
];

/** @type {Record<string, (question: NonNullable<View["question"]>) => any>} */
const QUESTIONS = {
  many: manyJobs,
  keys: () => ({
    title: "Keys",
    body: html`<dl class="keys">
      ${KEYS.map(
        ([key, meaning]) =>
          html`<div>
            <dt><kbd>${key}</kbd></dt>
            <dd>${meaning}</dd>
          </div>`,
      )}
    </dl>`,
    back: "Close",
  }),
  retry: ({ job }) => ({
    title: "Run this job again?",
    text: `${job?.kind} gets new attempts and starts when it is its turn.`,
    body: reason,
    confirm: "Run again",
  }),
  cancel: ({ job }) => ({
    title: "Cancel this job?",
    text:
      job?.state === "running"
        ? `Its worker is asked to stop ${job.kind}. If it finishes first, its result is kept.`
        : `${job?.kind} will not run.`,
    body: reason,
    confirm: "Cancel job",
    danger: true,
  }),
  resolve: () => ({
    title: "What happened?",
    text: "The last attempt stopped in a step that must not happen twice. Check whether it took effect.",
    body: html`
      <div class="choices" role="radiogroup" aria-labelledby="question">
        ${RESOLUTIONS.map(
          ([value, name, meaning]) => html`
            <label>
              <input type="radio" name="outcome" value="${value}" required />
              <span><strong>${name}</strong> ${meaning}</span>
            </label>
          `,
        )}
      </div>
      ${reason}
    `,
    confirm: "Save",
  }),
  delete_schedule: ({ schedule }) => ({
    title: `Delete the schedule ${schedule?.name}?`,
    text: "It submits no more jobs. Jobs that it has already submitted still run.",
    confirm: "Delete schedule",
    danger: true,
  }),
  clean_up: ({ found, periods }) => ({
    title: "Clean up old jobs",
    text: "Deletes what ended more than this many days ago. An empty field keeps everything.",
    body: html`
      <div class="periods">
        ${PERIODS.map(
          ([name, label]) => html`
            <label>
              <span>${label}</span>
              <input
                type="number"
                name="${name}"
                min="0"
                max="36500"
                step="any"
                value="${periods?.[name]}"
              />
            </label>
          `,
        )}
      </div>
      ${found && html`<p class="notice" role="status">${found}</p>`}
    `,
    confirm: found ? "Delete them" : "Count them first",
    danger: Boolean(found),
  }),
};
