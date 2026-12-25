/** When a schedule runs: in words, and as fields that a person fills in instead of a cron rule. */

import { html } from "./html.js";

/**
 * @typedef {object} Times What the fields hold.
 * @property {string} often
 * @property {string} minutes Every so many minutes.
 * @property {string} hours Every so many hours.
 * @property {string} minute The minute of the hour.
 * @property {string} at The time of the day.
 * @property {string[]} days Days of the week, Sunday is 0.
 * @property {string} day The day of the month.
 * @property {string} rule
 * @property {string} zone
 */

/** Steps that divide the hour and the day evenly, so that every pause is as long as the last. */
const MINUTES = ["1", "2", "3", "5", "10", "15", "20", "30"];
const HOURS = ["1", "2", "3", "4", "6", "8", "12"];
const DAYS = ["1", "2", "3", "4", "5", "6", "0"];
const NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
const SHORT = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

const OFTEN = [
  ["minutes", "Every few minutes"],
  ["hours", "Every few hours"],
  ["day", "Every day"],
  ["week", "On days of the week"],
  ["month", "On a day of the month"],
  ["rule", "By a cron rule"],
];

/** @param {string} minute @param {string} hour */
const clock = (minute, hour) => `${hour.padStart(2, "0")}:${minute.padStart(2, "0")}`;

/** @param {string} text @param {number} limit */
const isBelow = (text, limit) => /^\d{1,2}$/.test(text) && Number(text) < limit;

/** Read a list of weekdays such as MON-FRI or 1,3. @param {string} text */
function weekdays(text) {
  /** @param {string} name */
  const numberOf = (name) => (/^[0-7]$/.test(name) ? Number(name) : SHORT.indexOf(name));
  const days = new Set();
  for (const part of text.toUpperCase().split(",")) {
    const [first, last = first] = part.split("-").map(numberOf);
    if (first < 0 || last < first) return undefined;
    for (let day = first; day <= last; day += 1) days.add(String(day % 7));
  }
  return DAYS.filter((day) => days.has(day));
}

/** Fill the fields from a rule. One that they cannot show stays a rule. @param {string} rule @param {string} zone @returns {Times} */
export function toTimes(rule, zone) {
  const times = {
    often: "rule",
    minutes: "15",
    hours: "8",
    minute: "0",
    at: "09:00",
    days: ["1", "2", "3", "4", "5"],
    day: "1",
    rule,
    zone,
  };
  const [minute, hour, day, month, weekday] = rule.split(" ");
  if (month !== "*") return times;
  const everyDay = day === "*" && weekday === "*";
  const everyMinutes = minute === "*" ? "1" : minute.replace("*/", "");
  if (everyDay && hour === "*" && /^\*(\/|$)/.test(minute) && MINUTES.includes(everyMinutes)) {
    return { ...times, often: "minutes", minutes: everyMinutes };
  }
  if (!isBelow(minute, 60)) return times;
  const everyHours = hour === "*" ? "1" : hour.replace("*/", "");
  if (everyDay && /^\*(\/|$)/.test(hour) && HOURS.includes(everyHours)) {
    return { ...times, often: "hours", hours: everyHours, minute: String(Number(minute)) };
  }
  if (!isBelow(hour, 24)) return times;
  const at = clock(minute, hour);
  if (everyDay) return { ...times, often: "day", at };
  const days = day === "*" ? weekdays(weekday) : undefined;
  if (days) return { ...times, often: "week", at, days };
  const isDay = weekday === "*" && isBelow(day, 32);
  return isDay ? { ...times, often: "month", at, day: String(Number(day)) } : times;
}

/** Every so many minutes or hours, in a rule. @param {string} count */
const step = (count) => (count === "1" ? "*" : `*/${count}`);

/** At a time of the day, on these days. @param {string} at @param {string} days */
const timeOn = (at, days) => {
  const [hour, minute] = at.split(":").map(Number);
  return at && days && `${minute} ${hour} ${days}`;
};

/** @type {Record<string, (times: Times) => string>} */
const RULES = {
  minutes: ({ minutes }) => `${step(minutes)} * * * *`,
  hours: ({ hours, minute }) =>
    isBelow(minute, 60) ? `${Number(minute)} ${step(hours)} * * *` : "",
  day: ({ at }) => timeOn(at, "* * *"),
  week: ({ at, days }) => timeOn(at, days.length > 0 ? `* * ${days.join(",")}` : ""),
  month: ({ at, day }) =>
    timeOn(at, isBelow(day, 32) && Number(day) > 0 ? `${Number(day)} * *` : ""),
  rule: ({ rule }) => rule.trim(),
};

/** The rule that the fields stand for, or an empty text while one is missing. @param {Times} times */
export const toRule = (times) => RULES[times.often](times);

/** @param {string[]} days */
function namesOf(days) {
  const chosen = days.join("");
  if (chosen === "12345") return "Monday to Friday";
  if (chosen === "60") return "Saturday and Sunday";
  if (days.length === 1) return `Every ${NAMES[Number(days[0])]}`;
  return days.map((day) => NAMES[Number(day)].slice(0, 3)).join(", ");
}

/** @type {Record<string, (times: Times) => string>} */
const WORDS = {
  minutes: ({ minutes }) => (minutes === "1" ? "Every minute" : `Every ${minutes} minutes`),
  hours: ({ hours, minute }) => {
    const past = minute === "0" ? "" : `, at minute ${minute}`;
    return (hours === "1" ? "Every hour" : `Every ${hours} hours`) + past;
  },
  day: ({ at }) => `Every day at ${at}`,
  week: ({ at, days }) => `${namesOf(days)} at ${at}`,
  month: ({ at, day }) => `Day ${day} of the month at ${at}`,
};

/** Say when a rule runs. A rule without words is shown as it is. @param {string} rule */
export function inWords(rule) {
  const times = toTimes(rule, "");
  const words = WORDS[times.often]?.(times);
  return words ? html`${words}` : html`<code>${rule}</code>`;
}

/** @param {string} name @param {string} label @param {string[][]} choices @param {string} chosen */
export const select = (name, label, choices, chosen) => html`
  <label class="wide">
    <span>${label}</span>
    <select name="${name}">
      ${choices.map(
        ([value, text]) =>
          html`<option value="${value}" ${value === chosen ? "selected" : ""}>${text}</option>`,
      )}
    </select>
  </label>
`;

/** @param {Times} times */
const time = ({ at }) => html`
  <label class="wide">
    <span>At</span><input type="time" name="at" value="${at}" required />
  </label>
`;

/** @type {Record<string, (times: Times) => unknown>} */
const FIELDS = {
  minutes: ({ minutes }) =>
    select(
      "minutes",
      "Minutes",
      MINUTES.map((each) => [each, each]),
      minutes,
    ),
  hours: ({ hours, minute }) => html`
    ${select(
      "hours",
      "Hours",
      HOURS.map((each) => [each, each]),
      hours,
    )}
    <label class="wide">
      <span>At minute</span>
      <input type="number" name="minute" min="0" max="59" value="${minute}" required />
    </label>
  `,
  day: time,
  week: (times) => html`
    <fieldset class="days">
      <legend>Days</legend>
      ${DAYS.map(
        (day) => html`
          <label>
            <input
              type="checkbox"
              name="days"
              value="${day}"
              aria-label="${NAMES[Number(day)]}"
              ${times.days.includes(day) ? "checked" : ""}
            />
            <span aria-hidden="true">${NAMES[Number(day)].slice(0, 2)}</span>
          </label>
        `,
      )}
    </fieldset>
    ${time(times)}
  `,
  month: (times) => html`
    <label class="wide">
      <span>Day</span>
      <input type="number" name="day" min="1" max="31" value="${times.day}" required />
    </label>
    ${time(times)}
  `,
  rule: ({ rule }) => html`
    <label class="wide whole">
      <span>Minute, hour, day of the month, month, day of the week</span>
      <input
        class="code"
        name="rule"
        value="${rule}"
        maxlength="200"
        autocomplete="off"
        autocapitalize="off"
        spellcheck="false"
        required
      />
    </label>
  `,
};

/** Every zone the browser knows. The server checks the chosen one. */
const zones = () => ["UTC", ...(Intl.supportedValuesOf?.("timeZone") ?? [])];

/**
 * @param {Times} times
 * @param {{ runs?: string[], wrong?: string }} answer What the server says about them.
 */
export const timesFields = (times, { runs, wrong }) => html`
  <div class="recurrence" data-key="${times.often}">
    ${select("often", "How often", OFTEN, times.often)} ${FIELDS[times.often](times)}
    <label class="wide whole">
      <span>Time zone</span>
      <input name="zone" value="${times.zone}" list="zones" autocomplete="off" required />
      <datalist id="zones">
        ${zones().map((zone) => html`<option value="${zone}"></option>`)}
      </datalist>
    </label>
  </div>
  <p class="coming ${wrong ? "wrong" : ""}" role="status">${wrong ?? nextRuns(runs, times.zone)}</p>
`;

/** @param {string[] | undefined} runs @param {string} zone */
const nextRuns = (runs, zone) => html`
  <span>Next runs</span> ${runs?.map((run) => html`<b>${inZone(run, zone)}</b>`)}
`;

/** Write a run in its zone, or in UTC when the browser is older than the zone. @param {string} run @param {string} zone */
function inZone(run, zone) {
  try {
    return clockIn(zone).format(new Date(run));
  } catch (error) {
    if (!(error instanceof RangeError)) throw error;
    return `${clockIn("UTC").format(new Date(run))} UTC`;
  }
}

/** @param {string} timeZone */
const clockIn = (timeZone) =>
  new Intl.DateTimeFormat("en", {
    weekday: "short",
    day: "numeric",
    month: "short",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
    timeZone,
  });

/** Read the fields of an open dialog over what was chosen before. @param {Times} times @param {FormData} said @returns {Times} */
export function readTimes(times, said) {
  const given = /** @type {Partial<Times>} */ (
    Object.fromEntries(
      [...said].filter(([name, value]) => name in times && typeof value === "string"),
    )
  );
  return {
    ...times,
    ...given,
    zone: (given.zone ?? times.zone).trim(),
    days: said.has("at") && times.often === "week" ? said.getAll("days").map(String) : times.days,
  };
}
