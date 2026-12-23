/** The order of the list, and the bar with its pages. */

import { day, number } from "./format.js";
import { html } from "./html.js";
import { computePagination, paginationSlots } from "./table-core.js";

/** @typedef {import("./fairlane-ui.js").View} View */
/** @typedef {import("./table-core.js").Sort} Sort */

export const ROWS = [25, 50, 100, 200];

/** What the list can be ordered by. The first is the order that it has by itself. */
export const SORTS = ["submitted", "state", "kind", "tenant", "owner", "attempts", "time"];

/** The newest jobs come first until somebody chooses another order. @type {{ key: string, dir: "asc" | "desc" }} */
const BY_ITSELF = { key: "submitted", dir: "desc" };

/** @param {Sort} sort */
export const inForce = ({ key, dir }) => (key && dir ? { key, dir } : BY_ITSELF);

/** Every other order is about the newest jobs, whichever way it goes. @param {Sort} sort */
export function oldestFirst(sort) {
  const { key, dir } = inForce(sort);
  return key === "submitted" && dir === "asc";
}

/** @param {string} name @param {string} label @param {string} look @param {Sort} sort */
export function heading(name, label, look, sort) {
  const { key, dir } = inForce(sort);
  const order = dir === "asc" ? "ascending" : "descending";
  return html`
    <th scope="col" class="${look}" aria-sort="${key === name ? order : "none"}">
      <button type="button" data-do="sort" data-sort="${name}">
        ${label}<svg viewBox="0 0 16 16" aria-hidden="true">
          <path d="M8 3v10M4.5 9.5 8 13l3.5-3.5" />
        </svg>
      </button>
    </th>
  `;
}

/** On a narrow screen the table has no headings to click. @param {Sort} sort */
export function orderChoice(sort) {
  const { key, dir } = inForce(sort);
  const chosen = `${key}:${dir}`;
  const orders = [
    ["submitted:desc", "Newest first"],
    ["submitted:asc", "Oldest first"],
    ["time:desc", "Latest change first"],
    ["attempts:desc", "Most attempts first"],
    ["state:asc", "By state"],
    ["kind:asc", "By kind"],
  ];
  return html`
    <label class="order"
      ><span>Order</span>
      <select name="order">
        ${orders.map(
          ([value, name]) =>
            html`<option value="${value}" ${value === chosen ? "selected" : ""}>${name}</option>`,
        )}
      </select>
    </label>
  `;
}

/** @param {View} view */
export function pager({ jobs, found, page, rows, sort }) {
  if (!jobs || !found) return null;
  const { total, more } = found;
  const { totalPages, safePage, fromIndex, toIndex } = computePagination({
    page,
    limit: rows,
    total,
  });
  const which = oldestFirst(sort) ? "oldest" : "newest";
  const amount = more ? `the ${which} ${number(total)}` : number(total);
  return html`
    <footer class="pager">
      <p role="status">
        ${total === 0 ? "No jobs" : html`<b>${number(fromIndex)}–${number(toIndex)}</b> of ${amount}`}
      </p>
      ${more && html`<p class="hint">Choose a time to see the others.</p>`} ${searched(found, sort)}
      <label class="rows"
        ><span>Rows</span>
        <select name="rows">
          ${ROWS.map(
            (each) => html`<option ${each === rows ? "selected" : ""}>${String(each)}</option>`,
          )}
        </select>
      </label>
      <nav aria-label="Pages">
        ${step("Previous page", "M10 3.5 5.5 8l4.5 4.5", safePage - 1, totalPages)}
        ${paginationSlots(safePage, totalPages).map(({ item, key }) =>
          item === "ellipsis" ? gap(key) : pageButton(item, safePage),
        )}
        <span class="place">${number(safePage)} of ${number(totalPages)}</span>
        ${step("Next page", "M6 3.5 10.5 8 6 12.5", safePage + 1, totalPages)}
      </nav>
    </footer>
  `;
}

/** @param {string} key */
const gap = (key) => html`<span class="gap" data-key="${key}">…</span>`;

/** @param {number} page @param {number} shown */
const pageButton = (page, shown) => html`
  <button
    type="button"
    class="page"
    data-key="page-${page}"
    data-do="turn"
    data-page="${page}"
    aria-label="Page ${page}"
    ${page === shown ? html`aria-current="page"` : ""}
  >
    ${number(page)}
  </button>
`;

/** @param {string} label @param {string} arrow @param {number} page @param {number} last */
const step = (label, arrow, page, last) => html`
  <button
    type="button"
    class="icon"
    data-key="${label}"
    data-do="turn"
    data-page="${page}"
    aria-label="${label}"
    ${page < 1 || page > last ? "disabled" : ""}
  >
    <svg viewBox="0 0 16 16" aria-hidden="true"><path d="${arrow}" /></svg>
  </button>
`;

/**
 * No index finds a kind or an error, so a search in a very long queue ends before its end.
 * @param {{ searched_to: string | null }} found @param {Sort} sort
 */
export function searched({ searched_to: reached }, sort) {
  if (!reached) return null;
  const [side, others] = oldestFirst(sort) ? ["before", "newer"] : ["since", "older"];
  return html`
    <p class="hint">
      Looked at jobs ${side} ${day(reached)}.
      <button type="button" class="link" data-do="searchOn">Look at ${others} jobs</button>
    </p>
  `;
}
