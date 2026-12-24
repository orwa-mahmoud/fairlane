/** Times and numbers the way a person says them. */

import { html } from "./html.js";

const NUMBER = new Intl.NumberFormat("en");
const RELATIVE = new Intl.RelativeTimeFormat("en", { numeric: "auto", style: "short" });
const EXACT = new Intl.DateTimeFormat("en", { dateStyle: "medium", timeStyle: "medium" });

/** @type {[Intl.RelativeTimeFormatUnit, number][]} */
const UNITS = [
  ["day", 86_400],
  ["hour", 3_600],
  ["minute", 60],
  ["second", 1],
];

/** @param {number} value */
export const number = (value) => NUMBER.format(value);

const NONE = html`<i>none</i>`;

/** A tenant or an owner, which a job need not have. @param {string | null} name */
export const nameOrNone = (name) => name ?? NONE;

/** @param {string} time */
export const exact = (time) => EXACT.format(new Date(time));

/** @param {string} time @param {number} now */
export function ago(time, now) {
  const seconds = (Date.parse(time) - now) / 1000;
  const [unit, size] = UNITS.find(([, length]) => Math.abs(seconds) >= length) ?? ["second", 1];
  return RELATIVE.format(Math.trunc(seconds / size), unit);
}

const CLOCK = new Intl.DateTimeFormat("en", { timeStyle: "medium", hourCycle: "h23" });
const DAY = new Intl.DateTimeFormat("en", {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

/** @param {string} time */
export const day = (time) => DAY.format(new Date(time));

/** The hour of today, or the day too. @param {string} time @param {number} now */
export function onClock(time, now) {
  const date = new Date(time);
  const today = date.toDateString() === new Date(now).toDateString();
  return today ? CLOCK.format(date) : DAY.format(date);
}

/** How long something took, in the two largest units. @param {number} milliseconds */
export function duration(milliseconds) {
  const seconds = Math.max(0, milliseconds) / 1000;
  if (seconds > 0 && seconds < 1) return `${Math.round(milliseconds)} ms`;
  if (seconds < 10) return `${Math.round(seconds * 10) / 10} s`;
  const parts = [
    [Math.floor(seconds / 86_400), "d"],
    [Math.floor(seconds / 3_600) % 24, "h"],
    [Math.floor(seconds / 60) % 60, "min"],
    [Math.floor(seconds) % 60, "s"],
  ];
  const first = parts.findIndex(([amount]) => amount !== 0);
  return parts
    .slice(first, first + 2)
    .filter(([amount]) => amount !== 0)
    .map(([amount, unit]) => `${amount} ${unit}`)
    .join(" ");
}

/** @param {string} word @returns {(time: string, now: number) => string} */
const coming = (word) => (time, now) =>
  // A job that nobody has started yet stays delayed after its time.
  `${Date.parse(time) > now ? word : "due"} ${ago(time, now)}`;

/** How a time is said. Whole seconds only, so that the text of a running job does not flicker. */
const SAYS = {
  ago,
  exact,
  onClock,
  starts: coming("starts"),
  again: coming("again"),
  for: (/** @type {string} */ time, /** @type {number} */ now) =>
    `for ${duration(Math.floor((now - Date.parse(time)) / 1000) * 1000)}`,
};

/** @typedef {keyof typeof SAYS} Say */

/** A time that shows its exact value on demand. @param {string} time @param {Say} say */
export const at = (time, say, now = Date.now()) =>
  html`<time datetime="${time}" title="${exact(time)}" data-say="${say}"
    >${SAYS[say](time, now)}</time
  >`;

/** Let the times on the page go on. Nothing else changes. @param {ParentNode} root */
export function tick(root, now = Date.now()) {
  for (const element of root.querySelectorAll("time[data-say]")) {
    const { dateTime, dataset } = /** @type {HTMLTimeElement} */ (element);
    const text = SAYS[/** @type {Say} */ (dataset.say)](dateTime, now);
    if (element.textContent !== text) element.textContent = text;
  }
}
