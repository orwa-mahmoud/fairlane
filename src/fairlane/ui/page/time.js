/** The time that a list is about: a period that moves with the clock, or a from and a to. */

import { day } from "./format.js";
import { html } from "./html.js";
import { resolveRelativeRange } from "./table-core.js";

/** @typedef {import("./address.js").Filters} Filters */

const HOUR = 3_600_000;

/** @type {[string, string][]} */
export const PERIODS = [
  ["hours:1", "Last hour"],
  ["hours:24", "Last 24 hours"],
  ["today", "Today"],
  ["yesterday", "Yesterday"],
  ["last:7", "Last 7 days"],
  ["last:30", "Last 30 days"],
];

/** @param {number} time */
const iso = (time) => new Date(time).toISOString();

/**
 * The first moment, and the one after the last. An empty text leaves that side open.
 * @param {Pick<Filters, "time" | "since" | "until">} filters
 */
export function between({ time, since, until }, now = Date.now()) {
  if (time.startsWith("hours:")) {
    return { since: iso(now - Number(time.slice("hours:".length)) * HOUR), until: "" };
  }
  const range = time ? resolveRelativeRange(time, now) : undefined;
  if (!range) return { since, until };
  return { since: iso(range.startMs), until: range.endMs < now ? iso(range.endMs + 1) : "" };
}

/** What a field for a date and a time shows, which has no zone. @param {string} time */
export function toField(time) {
  if (!time) return "";
  const date = new Date(time);
  return iso(date.getTime() - date.getTimezoneOffset() * 60_000).slice(
    0,
    "2026-01-31T08:00".length,
  );
}

/** @param {string} value */
export const fromField = (value) => (value ? new Date(value).toISOString() : "");

/** @param {Filters} filters */
function chosenTime({ time, since, until }) {
  if (time) return PERIODS.find(([period]) => period === time)?.[1] ?? "Any time";
  if (since && until) return `${day(since)} – ${day(until)}`;
  if (since) return `From ${day(since)}`;
  return until ? `Before ${day(until)}` : "Any time";
}

/** Choose a period with one click, or give the two dates. @param {{ filters: Filters }} view */
export function timeFilter({ filters }) {
  const { since, until } = between(filters);
  const used = Boolean(filters.time || filters.since || filters.until);
  const swapped = since && until && since >= until;
  const [from, to] = [toField(since), toField(until)];
  return html`
    <details class="time ${used ? "used" : ""}">
      <summary>
        <svg viewBox="0 0 16 16" aria-hidden="true">
          <path d="M2.75 4.25h10.5v9H2.75zM2.75 7h10.5M5.5 2.5v3M10.5 2.5v3" />
        </svg>
        <span>Submitted</span> <b>${chosenTime(filters)}</b>
      </summary>
      <div>
        <div class="times" role="group" aria-label="When the jobs were submitted">
          <div class="ready">
            ${[["", "Any time"], ...PERIODS].map(
              ([period, name]) => html`
                <button
                  type="button"
                  class="quiet"
                  data-do="chooseTime"
                  data-time="${period}"
                  aria-pressed="${String(period ? filters.time === period : !used)}"
                >
                  ${name}
                </button>
              `,
            )}
          </div>
          <div class="dates">
            <label class="wide"
              ><span>From</span>
              <input type="datetime-local" name="since" value="${from}" max="${to}"
            /></label>
            <label class="wide"
              ><span>To</span>
              <input type="datetime-local" name="until" value="${to}" min="${from}"
            /></label>
            ${swapped && html`<p class="wrong" role="alert">From is not before To.</p>`}
          </div>
        </div>
      </div>
    </details>
  `;
}
