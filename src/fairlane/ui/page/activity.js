/** A small picture of the last hour: how many jobs succeeded and failed. */

import { number } from "./format.js";
import { html } from "./html.js";

/** @typedef {{ starts_at: string, succeeded: number, failed: number }} Period */

const HEIGHT = 40;
const STEP = 6;
/** One failed job among thousands still has to be seen. */
const SMALLEST = 2;
const CLOCK = new Intl.DateTimeFormat("en", { hour: "numeric", minute: "2-digit" });

/**
 * @param {Period[] | undefined} periods
 * @param {number} stopAt  where the server stops to count the jobs of a period
 */
export function activityView(periods, stopAt) {
  if (!periods) return null;
  const total = (/** @type {"succeeded" | "failed"} */ name) =>
    periods.reduce((sum, period) => sum + period[name], 0);
  const [succeeded, failed] = [total("succeeded"), total("failed")];
  const more = (/** @type {"succeeded" | "failed"} */ name) =>
    periods.some((period) => period[name] >= stopAt) ? "+" : "";
  const all = `${number(succeeded)}${more("succeeded")}`;
  const bad = `${number(failed)}${more("failed")}`;
  const most = Math.max(1, ...periods.map((period) => period.succeeded + period.failed));
  const summary = `${all} succeeded, ${bad} failed`;
  const height = (/** @type {number} */ jobs) =>
    jobs === 0 ? 0 : Math.max(SMALLEST, (jobs / most) * (HEIGHT - SMALLEST));
  return html`
    <figure class="activity">
      <figcaption>
        Last hour <span><b>${all}</b> succeeded</span>
        <span class="${failed ? "bad" : ""}"><b>${bad}</b> failed</span>
      </figcaption>
      <svg
        viewBox="0 0 ${periods.length * STEP} ${HEIGHT}"
        preserveAspectRatio="none"
        role="img"
        aria-label="In the last hour: ${summary}"
      >
        ${periods.map((period, index) => {
          const [good, trouble] = [height(period.succeeded), height(period.failed)];
          const x = index * STEP;
          const starts = CLOCK.format(new Date(period.starts_at));
          return html`
            <g>
              <title>
                From ${starts}: ${number(period.succeeded)} succeeded, ${number(period.failed)}
                failed
              </title>
              <rect class="space" x="${x}" y="0" width="${STEP}" height="${HEIGHT}" />
              <rect
                class="good"
                x="${x}"
                y="${HEIGHT - good}"
                width="${STEP - 1}"
                height="${good}"
              />
              <rect
                class="bad"
                x="${x}"
                y="${HEIGHT - good - trouble}"
                width="${STEP - 1}"
                height="${trouble}"
              />
            </g>
          `;
        })}
      </svg>
    </figure>
  `;
}
