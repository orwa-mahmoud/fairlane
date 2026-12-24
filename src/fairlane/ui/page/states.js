/** The states of a job: their order, names and signs. */

import { html, raw } from "./html.js";

const SIGNS = {
  scheduled: '<circle cx="8" cy="8" r="5.5"/><path d="M8 5v3l2 1.5"/>',
  waiting: '<circle cx="8" cy="8" r="5.5" stroke-dasharray="2.2 2.1"/>',
  running: '<circle cx="8" cy="8" r="5.5"/><path d="M8 5a3 3 0 0 1 0 6Z" fill="currentColor"/>',
  retrying: '<path d="M13 8a5 5 0 1 1-1.6-3.7M13 2.5V5h-2.5"/>',
  uncertain:
    '<circle cx="8" cy="8" r="5.5"/><path d="M6.4 6.6a1.6 1.6 0 1 1 2.2 1.5c-.4.2-.6.5-.6.9M8 11v.1"/>',
  failed: '<circle cx="8" cy="8" r="5.5"/><path d="m6 6 4 4m0-4-4 4"/>',
  succeeded: '<path d="m3.5 8.5 3 3 6-7"/>',
  cancelled: '<circle cx="8" cy="8" r="5.5"/><path d="M5 8h6"/>',
  lost: '<path d="M8 2.75 14 13H2Z"/><path d="M8 6.5v3M8 11v.1"/>',
};

/** @typedef {keyof typeof SIGNS} State */

/** What an operator asks first: what is on its way, what needs a person, what is over. */
export const GROUPS = /** @type {const} */ ([
  { name: "On the way", states: ["scheduled", "waiting", "running", "retrying"] },
  { name: "Needs you", states: ["uncertain", "failed"] },
  { name: "Ended", states: ["succeeded", "cancelled"] },
]);

export const STATES = GROUPS.flatMap(({ states }) => /** @type {string[]} */ ([...states]));

/** The states that have an error to look into. @type {string[]} */
export const TROUBLE = ["failed", "uncertain", "retrying"];

/** @param {string} text */
export const capital = (text) => text.charAt(0).toUpperCase() + text.slice(1);

/** @param {string} state */
export const sign = (state) =>
  html`<svg class="sign" viewBox="0 0 16 16" aria-hidden="true">
    ${raw(SIGNS[/** @type {State} */ (state)] ?? "")}
  </svg>`;

/** @typedef {Pick<import("./api.js").Job, "state" | "worker_lost_at">} Standing */

/** Its state, or that it only counts as running because nobody has taken it over. @param {Standing} job */
export const standing = ({ state, worker_lost_at }) => (worker_lost_at ? "lost" : state);

/** @param {Standing} job */
export const badge = (job) => {
  const now = standing(job);
  const name = now === "lost" ? "Worker lost" : capital(now);
  return html`<span class="state ${now}">${sign(now)}${name}</span>`;
};
