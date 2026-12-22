/** Keeps what the page shows in the address, so that it can be shared, reloaded and gone back to. */

import { STATES } from "./states.js";

/** The names are the page's own, because the app may have a "state" or a "job" in its address. */
const PREFIX = "fl-";
const TEXTS = /** @type {const} */ (["id", "kind", "error", "tenant", "owner"]);

export const NO_FILTERS = {
  states: /** @type {string[]} */ ([]),
  id: "",
  kind: "",
  error: "",
  tenant: "",
  owner: "",
};

/** @typedef {typeof NO_FILTERS} Filters */

/**
 * @typedef {object} Shown
 * @property {string} section
 * @property {Filters} filters
 * @property {string} job The id of the open job, or nothing.
 * @property {string} schedule The key of the open schedule, or nothing.
 */

/** @param {URL} address @returns {Shown} */
export function read({ searchParams }) {
  const given = (/** @type {string} */ name) => searchParams.get(PREFIX + name) ?? "";
  const filters = { ...NO_FILTERS };
  for (const name of TEXTS) filters[name] = given(name);
  filters.states = STATES.filter((state) => given("state").split(",").includes(state));
  return {
    section: given("section") || "jobs",
    filters,
    job: given("job"),
    schedule: given("schedule"),
  };
}

/** The same address, about what is shown now. @param {URL} address @param {Shown} shown */
export function write(address, { section, filters, job, schedule }) {
  const changed = new URL(address);
  const all = {
    section: section === "jobs" ? "" : section,
    state: filters.states.join(","),
    ...Object.fromEntries(TEXTS.map((name) => [name, filters[name]])),
    job,
    schedule,
  };
  for (const [name, value] of Object.entries(all)) {
    if (value) changed.searchParams.set(PREFIX + name, value);
    else changed.searchParams.delete(PREFIX + name);
  }
  return changed;
}
