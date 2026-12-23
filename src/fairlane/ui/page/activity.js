/** The last hour in bars: how many jobs succeeded and failed. */

import { number } from "./format.js";
import { html } from "./html.js";

/** @typedef {{ starts_at: string, succeeded: number, failed: number }} Period */
/** @typedef {"succeeded" | "failed"} Outcome */

const HEIGHT = 44;
/** One failed job among thousands still has to be seen. */
const SMALLEST = 3;
const CLOCK = new Intl.DateTimeFormat("en", { hour: "numeric", minute: "2-digit" });

/**
 * @param {Period[] | undefined} periods
 * @param {number} stopAt  where the server stops to count the jobs of a period
 */
export function activityView(periods, stopAt) {
  if (!periods) return html`<figure class="activity" aria-busy="true"></figure>`;
  const total = (/** @type {Outcome} */ name) =>
    periods.reduce((sum, period) => sum + period[name], 0);
  const written = (/** @type {Outcome} */ name) =>
    number(total(name)) + (periods.some((period) => period[name] >= stopAt) ? "+" : "");
  const most = Math.max(1, ...periods.map((period) => period.succeeded + period.failed));
  const bar = (/** @type {Outcome} */ name, /** @type {Period} */ period) =>
    period[name] > 0 &&
    html`<svg
      class="${name}"
      height="${Math.max(SMALLEST, Math.round((period[name] / most) * HEIGHT))}"
    ></svg>`;
  return html`
    <figure class="activity">
      <figcaption>
        <h2>Last hour</h2>
        <p><b>${written("succeeded")}</b> <span class="key succeeded">succeeded</span></p>
        <p><b>${written("failed")}</b> <span class="key failed">failed</span></p>
      </figcaption>
      <div
        class="bars"
        role="img"
        aria-label="${written("succeeded")} succeeded and ${written("failed")} failed in the last hour"
      >
        ${periods.map(
          (period) => html`
            <div>
              ${bar("failed", period)} ${bar("succeeded", period)}
              <p class="tip">
                <b>From ${CLOCK.format(new Date(period.starts_at))}</b>
                <span class="key succeeded">${number(period.succeeded)} succeeded</span>
                <span class="key failed">${number(period.failed)} failed</span>
              </p>
            </div>
          `,
        )}
      </div>
      <p class="axis" aria-hidden="true">
        <span>${periods[0] && CLOCK.format(new Date(periods[0].starts_at))}</span>
        <span>Now</span>
      </p>
    </figure>
  `;
}
