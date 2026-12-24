/** Keeps what the page shows in the address, so that it can be shared, reloaded and gone back to. */

import { ROWS, SORTS } from "./pages.js";
import { STATES } from "./states.js";
import { PERIODS } from "./time.js";

/** The names are the page's own, because the app may have a "state" or a "job" in its address. */
const PREFIX = "fl-";
const TEXTS = /** @type {const} */ ([
  "id",
  "kind",
  "error",
  "error_code",
  "tenant",
  "owner",
  "time",
  "since",
  "until",
]);

export const NO_FILTERS = {
  states: /** @type {string[]} */ ([]),
  id: "",
  kind: "",
  error: "",
  error_code: "",
  tenant: "",
  owner: "",
  /** A period such as "today", or nothing. */
  time: "",
  since: "",
  until: "",
};

/** The page of the list, how many jobs it has, and its order. */
export const FIRST_PAGE = { page: 1, rows: 50, sort: /** @type {Sort} */ ({}) };

/** @typedef {typeof NO_FILTERS} Filters */
/** @typedef {typeof FIRST_PAGE} Place */
/** @typedef {import("./table-core.js").Sort} Sort */

/**
 * @typedef {object} Shown
 * @property {string} section
 * @property {Filters} filters
 * @property {Place} place
 * @property {string} job The id of the open job, or nothing.
 * @property {string} schedule The key of the open schedule, or nothing.
 */

/** @param {URL} address @returns {Shown} */
export function read({ searchParams }) {
  const given = (/** @type {string} */ name) => searchParams.get(PREFIX + name) ?? "";
  const filters = { ...NO_FILTERS };
  for (const name of TEXTS) filters[name] = given(name);
  filters.states = STATES.filter((state) => given("state").split(",").includes(state));
  if (!PERIODS.some(([period]) => period === filters.time)) filters.time = "";
  for (const side of /** @type {const} */ (["since", "until"])) {
    const time = Date.parse(filters[side]);
    filters[side] = Number.isNaN(time) ? "" : new Date(time).toISOString();
  }
  return {
    section: given("section") || "jobs",
    filters,
    place: placeIn(given),
    job: given("job"),
    schedule: given("schedule"),
  };
}

/** @param {(name: string) => string} given @returns {Place} */
function placeIn(given) {
  const [page, rows, key] = [Number(given("page")), Number(given("rows")), given("sort")];
  return {
    page: Number.isInteger(page) && page > 0 ? page : FIRST_PAGE.page,
    rows: ROWS.includes(rows) ? rows : FIRST_PAGE.rows,
    sort: SORTS.includes(key) ? { key, dir: given("order") === "desc" ? "desc" : "asc" } : {},
  };
}

/** The same address, about what is shown now. @param {URL} address @param {Shown} shown */
export function write(address, { section, filters, place, job, schedule }) {
  const changed = new URL(address);
  const all = {
    section: section === "jobs" ? "" : section,
    state: filters.states.join(","),
    ...Object.fromEntries(TEXTS.map((name) => [name, filters[name]])),
    page: place.page === FIRST_PAGE.page ? "" : String(place.page),
    rows: place.rows === FIRST_PAGE.rows ? "" : String(place.rows),
    sort: place.sort.key,
    order: place.sort.dir,
    job,
    schedule,
  };
  for (const [name, value] of Object.entries(all)) {
    if (value) changed.searchParams.set(PREFIX + name, value);
    else changed.searchParams.delete(PREFIX + name);
  }
  return changed;
}
