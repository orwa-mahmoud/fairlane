/** The <fairlane-ui> element: loads what is shown, and does what is clicked. */

import { RequestError, connect } from "./api.js";
import { FIRST_PAGE, NO_FILTERS, read, write } from "./address.js";
import { dialogView } from "./dialogs.js";
import { at, number, tick } from "./format.js";
import { html, update } from "./html.js";
import { jobView } from "./job.js";
import { jobsView } from "./jobs.js";
import { Live } from "./live.js";
import { CHANGEABLE, Many, every, these } from "./many.js";
import { scheduleKey, schedulesView, workersView } from "./others.js";
import { readTimes, toRule, toTimes } from "./recurrence.js";
import { inForce, oldestFirst } from "./pages.js";
import { STATES, TROUBLE } from "./states.js";
import { STYLE } from "./style.js";
import { computePagination, nextSort } from "./table-core.js";
import { between, fromField } from "./time.js";

/** @typedef {import("./api.js").Job} Job */
/** @typedef {import("./api.js").Schedule} Schedule */
/** @typedef {import("./recurrence.js").Times} Times */

/**
 * @typedef {object} Question What the open dialog asks about.
 * @property {string} action
 * @property {Job} [job]
 * @property {Schedule} [schedule]
 * @property {Schedule[]} [choices] The schedules to choose from, when none is open.
 * @property {string} [name] What a new schedule is called.
 * @property {boolean} [named] Somebody has written that name.
 * @property {Times} [times]
 * @property {string[]} [runs] When it runs next at these times.
 * @property {string} [wrong] What is wrong with these times.
 * @property {Record<string, number | null>} periods
 * @property {string} [found]
 * @property {string} [error]
 * @property {Many} [many] The jobs that are changed together.
 * @property {string} [about] Which jobs these are.
 * @property {string} [reason]
 */

/**
 * @typedef {object} Reasons Why the newest jobs of the list failed.
 * @property {{ kind: string, error: string, jobs: number, newest_at: string }[]} found
 * @property {number} looked_at
 * @property {boolean} more
 */

/**
 * @typedef {object} Found What the list has besides the jobs shown.
 * @property {number} total
 * @property {boolean} more There are more than that.
 * @property {string | null} searched_to Where a search goes on that has not looked at every job.
 */

/** @typedef {ReturnType<FairlaneUi["_view"]>} View */

/** The API takes no longer text to filter by. */
const LONGEST_FILTER = 200;
const COUNTS_STOP_AT = 10_000;
const TYPING_PAUSE = 300;
/** The picture of the last hour changes slowly. */
const ACTIVITY_PAUSE = 60_000;
/** How many names the page remembers for each field, to choose from. */
const MOST_KNOWN = 200;
/** How long the page waits before it asks again, while jobs run and while none do. */
const BUSY_PAUSE = 3_000;
const QUIET_PAUSE = 15_000;
/** The page waits at least this many times as long as the last load took. */
const TIMES_IDLE = 10;
/** Days after which finished work may go, as in Python's ``Retention``. */
const PERIODS = { succeeded_days: 7, failed_days: 30, history_days: 30, key_days: 30 };
/** Answers after which asking again is of no use. */
const REFUSED = new Set([401, 403]);
/** Answers about a job or a schedule that is no longer there for this user. */
const GONE = new Set([403, 404]);
/** @typedef {"jobs" | "schedules" | "workers"} Section */

/** A server that renders the app's pages imports this file too, and has no elements. */
const Element = globalThis.HTMLElement ?? /** @type {typeof HTMLElement} */ (class {});

/** @type {CSSStyleSheet | undefined} */
let sheet;

/** What the filters offer. It grows with the jobs that were seen. */
const nothingKnown = () => ({
  kind: new Set(),
  error: new Set(),
  error_code: new Set(),
  tenant: new Set(),
  owner: new Set(),
});

export class FairlaneUi extends Element {
  static observedAttributes = ["api", "tenant", "owner"];

  /** What the page changes in the address. The attribute ``address="off"`` leaves it alone. */
  get _keepsAddress() {
    return this.getAttribute("address") !== "off";
  }

  /**
   * Headers for every request, for an app whose login is not a cookie.
   * A value that was set before this file was loaded is kept.
   * @type {HeadersInit | (() => HeadersInit | Promise<HeadersInit>)}
   */
  headers = Reflect.get(this, "headers") ?? {};

  /** @type {Section} */
  _section = "jobs";
  _filters = NO_FILTERS;
  /** @type {Job[] | undefined} */
  _jobs;
  /** The filters have changed, and the list has not yet. */
  _filtering = false;
  /** How many jobs the list has. @type {Found | undefined} */
  _found;
  /** @type {import("./address.js").Place} */
  _place = FIRST_PAGE;
  /** How long the latest load took. */
  _took = 0;
  /** @type {Reasons | undefined} */
  _reasons;
  /** @type {import("./activity.js").Period[] | undefined} */
  _activity;
  _activityAt = 0;
  /** On a narrow screen the filters are folded until they are wanted. */
  _showsFilters = false;
  _known = nothingKnown();
  /** The jobs that were chosen, to change them together. @type {Set<string>} */
  _chosen = new Set();
  /** Every job of the list is chosen, those that are not shown too. */
  _everything = false;
  /** Where a choice of several neighbours begins. @type {string | undefined} */
  _choseLast;
  /** What the address wants to be open, until it is found. */
  _wantedJob = "";
  _wantedSchedule = "";
  /** @type {Record<string, number> | undefined} */
  _counts;
  /** @type {Schedule[] | undefined} */
  _schedules;
  /** @type {import("./api.js").Worker[] | undefined} */
  _workers;
  /** What the user may do with all the work that the page is about. @type {string[]} */
  _actions = [];
  /** The tenant and the owner that ``_actions`` is about. @type {string | undefined} */
  _askedAbout;
  /** What the user may do with the open job or schedule. @type {string[]} */
  _allowed = [];
  /** @type {Schedule | undefined} */
  _schedule;
  /** @type {Job | undefined} */
  _job;
  /** @type {import("./api.js").Entry[] | undefined} */
  _history;
  /** @type {{ summary: string } | null} */
  _explanation = null;
  /** @type {import("./api.js").Content | undefined} */
  _content;
  /** @type {Question | undefined} */
  _question;
  /** @type {string | undefined} */
  _message;
  /** Why something that was clicked did not work. @type {string | undefined} */
  _error;
  /** Why the page could not be loaded again. @type {string | undefined} */
  _loadError;
  /** How the page learns about changes. The server says it. @type {"sse" | "poll" | "off"} */
  _mode = "off";
  _live = new Live({
    // While many jobs are changed, the list would change all the time. It is loaded at the end.
    load: () => this._question?.many?.running || this.reload(),
    streamed: () => this._section === "jobs",
    pause: () => {
      const pause = this._section === "jobs" && this._counts?.running ? BUSY_PAUSE : QUIET_PAUSE;
      // A search through a long queue is not repeated all the time.
      return Math.max(pause, this._took * TIMES_IDLE);
    },
    follow: (heard, signal) =>
      this._connection().follow("changes", heard, { query: this._scope(), signal }),
  });
  /** @type {number | undefined} */
  _loadedAt;
  _busy = false;
  _shows = { tenant: false, owner: false };
  _root = this.attachShadow({ mode: "open" });
  /** @type {AbortController | undefined} */
  _loading;
  /** @type {ReturnType<typeof setTimeout> | undefined} */
  _typing;
  /** @type {ReturnType<typeof setInterval> | undefined} */
  _clock;

  constructor() {
    super();
    if (!sheet) {
      sheet = new CSSStyleSheet();
      sheet.replaceSync(STYLE);
    }
    this._root.adoptedStyleSheets = [sheet];
    this._root.innerHTML = "<main></main><dialog aria-labelledby='question'></dialog>";
    this._root.addEventListener("click", (event) => this._clicked(event));
    this._root.addEventListener("submit", (event) => this._submitted(event));
    this._root.addEventListener("input", (event) => this._typed(event));
    this._root.addEventListener("keydown", (event) => this._pressed(event));
    this._dialog.addEventListener("close", () => {
      this._question = undefined;
    });
    this._dialog.addEventListener("cancel", (event) => {
      if (!this._question?.many?.running) return;
      event.preventDefault();
      this._closeQuestion();
    });
  }

  get _main() {
    return /** @type {HTMLElement} */ (this._root.querySelector("main"));
  }

  get _dialog() {
    return /** @type {HTMLDialogElement} */ (this._root.querySelector("dialog"));
  }

  connectedCallback() {
    this._clock = setInterval(() => tick(this._root), 1000);
    if (this._keepsAddress) {
      this._restore();
      addEventListener("popstate", this._wentBack);
    }
    if (this.hasAttribute("shortcuts")) document.addEventListener("keydown", this._pressedOutside);
    document.addEventListener("pointerdown", this._foldTimes);
    this._live.attach();
    this.reload();
  }

  disconnectedCallback() {
    removeEventListener("popstate", this._wentBack);
    document.removeEventListener("keydown", this._pressedOutside);
    document.removeEventListener("pointerdown", this._foldTimes);
    this._dropQuestion();
    clearInterval(this._clock);
    clearTimeout(this._typing);
    this._loading?.abort();
    this._live.detach();
  }

  /** The page is about something else now, so nothing of what it showed before may stay. */
  attributeChangedCallback() {
    this._known = nothingKnown();
    this._shows = { tenant: false, owner: false };
    this._error = this._message = undefined;
    this._place = { ...this._place, page: 1 };
    this._found = undefined;
    this._jobs = this._counts = this._schedules = this._workers = this._askedAbout = undefined;
    this._reasons = this._activity = undefined;
    this._activityAt = 0;
    this._chooseNone();
    this._dropQuestion();
    this._job = this._schedule = undefined;
    if (!this._sections().includes(this._section)) this._section = "jobs";
    if (this.isConnected) this.reload();
  }

  /** Load again what the page shows. Filters, the open job and the place in the list stay. */
  async reload() {
    this._loading?.abort();
    const loading = new AbortController();
    this._loading = loading;
    this._live.loading();
    this._draw();
    const began = performance.now();
    try {
      await this._load(loading.signal);
      if (loading.signal.aborted) return;
      this._took = performance.now() - began;
      this._loadError = undefined;
      this._loadedAt = Date.now();
      this._live.loaded(this._mode, JSON.stringify(this._scope()));
    } catch (error) {
      if (loading.signal.aborted) return;
      if (!(error instanceof RequestError)) throw error;
      this._live.failed(REFUSED.has(error.status));
      this._loadError = error.message;
      if (error.status === 0) {
        this._loadError += this._live.active
          ? " The page tries again by itself."
          : " Reload to try again.";
      }
    }
    this._draw();
  }

  /** @param {string} path @param {import("./api.js").Options} [options] */
  _request(path, options) {
    return this._connection().request(path, options);
  }

  /** An empty name is one that the app does not know yet. It must never stand for everybody. */
  _connection() {
    for (const name of ["tenant", "owner"]) {
      if (this.getAttribute(name) === "") {
        throw new RequestError(403, `Nothing is shown, because the ${name} of this page is empty.`);
      }
    }
    const { headers } = this;
    return connect(this.getAttribute("api") ?? "", {
      headers: () => (typeof headers === "function" ? headers() : headers),
      credentials: this.getAttribute("credentials") === "include" ? "include" : "same-origin",
    });
  }

  /** @param {AbortSignal} signal */
  async _load(signal) {
    const scope = this._scope();
    if (this._section === "workers") {
      const [{ workers }] = await Promise.all([
        this._request("workers", { signal }),
        this._loadActions(scope, signal),
      ]);
      this._workers = workers;
      return;
    }
    if (this._section === "schedules") {
      const [{ schedules }] = await Promise.all([
        this._request("schedules", { query: scope, signal }),
        this._schedule && this._refresh(this._loadSchedule(this._schedule, signal)),
        this._loadActions(scope, signal),
      ]);
      this._schedules = schedules;
      this._see(schedules);
      if (this._wantedSchedule) this._openWantedSchedule();
      return;
    }
    const query = this._query();
    const { since, until } = query;
    /** Shows each part as soon as it is there. @template T @param {Promise<T>} part @param {(answer: T) => void} keep */
    const show = async (part, keep) => {
      const answer = await part;
      if (signal.aborted) return;
      keep(answer);
      this._draw();
    };
    if (!this._isTrouble()) this._reasons = undefined;
    await Promise.all([
      show(
        this._request("jobs/page", { query: { ...query, ...this._paging() }, signal }),
        (list) => {
          this._list(list);
          if (this._wantedJob) this._openWanted();
        },
      ),
      show(
        this._request("counts", {
          query: { ...scope, since, until, stop_at: COUNTS_STOP_AT },
          signal,
        }),
        (answer) => {
          this._counts = answer.counts;
        },
      ),
      this._isTrouble() &&
        show(this._request("reasons", { query, signal }), ({ reasons, looked_at, more }) => {
          this._reasons = { found: reasons, looked_at, more };
          for (const { error } of reasons) this._remember("error", error);
        }),
      Date.now() - this._activityAt > ACTIVITY_PAUSE &&
        show(
          this._request("activity", { query: { ...scope, stop_at: COUNTS_STOP_AT }, signal }),
          ({ periods }) => {
            this._activity = periods;
            this._activityAt = Date.now();
          },
        ),
      this._job && this._refresh(this._loadJob(this._job, signal)),
      this._loadActions(scope, signal),
    ]);
  }

  /** The filters as the API takes them. */
  _query() {
    const { states, id, kind, error, error_code } = this._filters;
    const texts = { id, kind, error, error_code };
    return { ...this._scope(), state: states, ...texts, ...between(this._filters) };
  }

  _paging() {
    const { page, rows, sort } = this._place;
    const { key, dir } = inForce(sort);
    return { page, limit: rows, sort: key, order: dir };
  }

  /** Whether the list shows only jobs that have an error. */
  _isTrouble() {
    const { states } = this._filters;
    return states.length > 0 && states.every((state) => TROUBLE.includes(state));
  }

  /** @param {keyof FairlaneUi["_known"]} name @param {string | null} value */
  _remember(name, value) {
    const known = this._known[name];
    if (value && known.size < MOST_KNOWN) known.add(value);
  }

  /** @param {{ jobs: Job[] } & Found} list */
  _list({ jobs, ...found }) {
    this._found = found;
    const { page, rows: limit } = this._place;
    const { safePage } = computePagination({ page, limit, total: found.total });
    if (safePage !== page) {
      // The list has become shorter, or the address names a page that it never had.
      this._place = { ...this._place, page: safePage };
      this._keepAddress(false);
      if (found.total > 0) return void this.reload();
    }
    this._jobs = jobs;
    this._filtering = false;
    this._see(jobs);
    if (this._chosen.size > 0) {
      const shown = new Set(jobs.map(({ id }) => id));
      this._chosen = new Set([...this._chosen].filter((id) => shown.has(id)));
    }
  }

  /** What is open can be deleted meanwhile. The page then goes on without it. */
  async _refresh(/** @type {Promise<void>} */ loading) {
    const { _job: job, _schedule: schedule } = this;
    try {
      await loading;
    } catch (error) {
      if (!(error instanceof RequestError) || !GONE.has(error.status)) throw error;
      if (this._job !== job || this._schedule !== schedule) return;
      this._job = this._schedule = this._content = undefined;
      this._message = error.message;
    }
  }

  /** @param {Pick<Job, "id" | "tenant">} job @param {AbortSignal} [signal] */
  async _loadJob({ id, tenant }, signal) {
    const answer = await this._request("job", { query: { id, tenant }, signal });
    if (this._job?.id !== id) return;
    const { state, generation } = this._job;
    const changed = state !== answer.job.state || generation !== answer.job.generation;
    const content =
      this._content && changed && answer.actions.includes("view_data")
        ? await this._request("job/data", { query: { id, tenant }, signal })
        : this._content;
    if (this._job?.id !== id) return;
    // What was said about an action is old news once the job has ended.
    if (answer.job.state !== this._job.state && answer.job.finished_at) this._message = undefined;
    this._job = answer.job;
    this._content = content;
    this._allowed = answer.actions;
    this._history = answer.history;
    this._explanation = answer.explanation;
  }

  /** @param {Schedule} schedule @param {AbortSignal} [signal] */
  async _loadSchedule(schedule, signal) {
    const { name, tenant } = schedule;
    const answer = await this._request("schedule", { query: { name, tenant }, signal });
    if (!this._schedule || scheduleKey(this._schedule) !== scheduleKey(schedule)) return;
    this._schedule = answer.schedule;
    this._allowed = answer.actions;
  }

  /** @param {ReturnType<FairlaneUi["_scope"]>} scope @param {AbortSignal} signal */
  async _loadActions(scope, signal) {
    const about = JSON.stringify(scope);
    if (this._askedAbout === about) return;
    const answer = await this._request("actions", { query: scope, signal });
    this._actions = answer.actions;
    this._mode = answer.live;
    this._askedAbout = about;
  }

  /** The tenant and the owner that the list is about. The app's choice wins. */
  _whose() {
    const tenant = this.getAttribute("tenant") ?? this._filters.tenant;
    return tenant ? { tenant } : { all_tenants: true };
  }

  _scope() {
    return {
      ...this._whose(),
      owner: this.getAttribute("owner") ?? this._filters.owner,
    };
  }

  /** Workers serve every tenant, so a page about one tenant or owner leaves them out. */
  _sections() {
    /** @type {Section[]} */
    const sections = ["jobs", "schedules"];
    if (!this.hasAttribute("tenant") && !this.hasAttribute("owner")) sections.push("workers");
    return sections;
  }

  /** Show the tenant and the owner from the moment that anything has one. @param {any[]} rows */
  _see(rows) {
    for (const name of /** @type {const} */ (["tenant", "owner"])) {
      this._shows[name] ||= rows.some((row) => row[name] !== null);
      for (const row of rows) this._remember(name, row[name]);
    }
    for (const { kind, error_code } of rows) {
      this._remember("kind", kind);
      this._remember("error_code", error_code);
    }
  }

  _view() {
    return {
      section: this._section,
      sections: this._sections(),
      filters: this._filters,
      showsFilters: this._showsFilters,
      filtered: Object.values(this._filters).some((value) => value.length > 0),
      shows: {
        tenant: this._shows.tenant && !this.hasAttribute("tenant"),
        owner: this._shows.owner && !this.hasAttribute("owner"),
      },
      jobs: this._jobs,
      found: this._found,
      longer: (this._found?.total ?? 0) > (this._jobs?.length ?? 0),
      ...this._place,
      filtering: this._filtering,
      reasons: this._reasons,
      activity: this._activity,
      known: this._known,
      chosen: this._chosen,
      everything: this._everything,
      may: Object.keys(CHANGEABLE).filter((action) => this._actions.includes(action)),
      fits: (/** @type {string} */ action) => this._changeable(action).length > 0,
      total: this._everything ? this._total(this._filters.states) : undefined,
      link: this._keepsAddress ? location.href : undefined,
      counts: this._counts,
      countsStopAt: COUNTS_STOP_AT,
      schedules: this._schedules,
      workers: this._workers,
      canRun: this._actions.includes("run_schedule"),
      canAdd: this._actions.includes("add_schedule"),
      canCleanUp: this._actions.includes("clean_up") && !this._scope().owner,
      actions: this._allowed,
      schedule: this._schedule,
      job: this._job,
      history: this._history,
      explanation: this._explanation,
      content: this._content,
      question: this._question,
      message: this._message,
      error: this._loadError ?? this._error,
      live: this._mode !== "off" && this._loadError === undefined,
      loadedAt: this._loadedAt,
      loading: this._loadedAt === undefined && this._loadError === undefined,
      busy: this._busy,
      now: Date.now(),
      /** @type {unknown} */
      detail: null,
    };
  }

  _draw() {
    const view = this._view();
    view.detail = jobView(view);
    update(this._main, frame(view));
    if (this._question) update(this._dialog, html`${dialogView(view)}`);
  }

  /** @param {Event} event */
  _clicked(event) {
    const clicked = /** @type {Element} */ (event.target);
    const box = clicked.closest("input[data-choose]");
    if (box instanceof HTMLInputElement) {
      const range = event instanceof MouseEvent && event.shiftKey;
      return this._choose(box.dataset.choose ?? "", box.checked, range);
    }
    if (clicked.closest(".choice")) return;
    const target = clicked.closest("[data-do]");
    if (!(target instanceof HTMLElement) || target.matches(":disabled")) return;
    const { do: name = "", ...about } = target.dataset;
    this._do(name, about);
  }

  /** @param {string} name @param {DOMStringMap} about */
  _do(name, about) {
    switch (name) {
      case "openSection":
        this._section = /** @type {Section} */ (about.section);
        this._job = this._schedule = this._content = this._message = this._error = undefined;
        this._chooseNone();
        this._keepAddress(true);
        return this.reload();
      case "reload":
        this._error = undefined;
        return this.reload();
      case "toggleState": {
        const state = about.state ?? "";
        const states = this._filters.states;
        return this._filter({
          states: states.includes(state)
            ? states.filter((each) => each !== state)
            : [...states, state],
        });
      }
      case "clearStates":
        return this._filter({ states: [] });
      case "toggleFilters":
        if (!this._showsFilters) return this._goToFilters();
        this._showsFilters = false;
        return this._draw();
      case "clearFilters":
        return this._filter(NO_FILTERS);
      case "showReason":
        return this._filter({
          kind: about.kind,
          error: about.error?.slice(0, LONGEST_FILTER).trimEnd(),
        });
      case "chooseTime":
        this._foldTimes();
        return this._filter({ time: about.time, since: "", until: "" });
      case "searchOn":
        return this._searchOn();
      case "sort":
        return this._sort(nextSort(this._place.sort, about.sort ?? ""));
      case "turn":
        return this._turn({ page: Number(about.page) });
      case "chooseEverything":
        this._everything = true;
        return this._draw();
      case "chooseNone":
        this._chooseNone();
        return this._draw();
      case "askMany":
        return this._askMany(about.action ?? "");
      case "copy":
        return this._copy(about.text ?? "");
      case "openJob":
        return this._openJob(about.job);
      case "openSchedule":
        return this._openSchedule(about.schedule);
      case "close":
        return this._close();
      case "showContent":
        return this._showContent();
      case "ask":
        return this._ask(about);
      case "askAboutSchedules":
        return this._askAboutSchedules(about.action ?? "");
      case "closeQuestion":
        return this._closeQuestion();
      case "pause":
      case "resume":
      case "restore":
        return this._changeSchedule(name);
    }
  }

  /** @param {Partial<typeof NO_FILTERS>} change */
  _filter(change) {
    this._filters = { ...this._filters, ...change };
    this._place = { ...this._place, page: 1 };
    this._reasons = undefined;
    this._activityAt = this._scopeOf === JSON.stringify(this._scope()) ? this._activityAt : 0;
    this._scopeOf = JSON.stringify(this._scope());
    this._filtering = true;
    this._chooseNone();
    this._keepAddress(false);
    this._draw();
    return this.reload();
  }

  /** The tenant and the owner that the picture of the last hour is about. @type {string | undefined} */
  _scopeOf;

  /** Show another page, or the same list in another order. @param {Partial<import("./address.js").Place>} change */
  async _turn(change) {
    this._place = { ...this._place, ...change };
    this._filtering = true;
    this._chooseNone();
    this._keepAddress(true);
    await this.reload();
    const list = this._root.querySelector(".split");
    if (list && list.getBoundingClientRect().top < 0) list.scrollIntoView();
  }

  /** @param {import("./address.js").Sort} sort */
  _sort(sort) {
    const { key, dir } = inForce({});
    const itself = sort.key === key && sort.dir === dir;
    return this._turn({ page: 1, sort: itself ? {} : sort });
  }

  /** Go on with a search where it ended. */
  _searchOn() {
    const reached = this._found?.searched_to;
    if (!reached) return;
    const { since, until } = between(this._filters);
    const rest = oldestFirst(this._place.sort)
      ? { since: reached, until }
      : { since, until: reached };
    return this._filter({ time: "", ...rest });
  }

  /** Close the choice of a time, unless this is a click in it. @param {Event} [event] */
  _foldTimes = (event) => {
    const times = this._root.querySelector("details.time[open]");
    if (times && !event?.composedPath().includes(times)) times.removeAttribute("open");
  };

  _chooseNone() {
    this._chosen = new Set();
    this._everything = false;
    this._choseLast = undefined;
  }

  /** @param {string} id The job, or "all" that are shown. @param {boolean} on @param {boolean} range */
  _choose(id, on, range) {
    const shown = (this._jobs ?? []).map((job) => job.id);
    const chosen = new Set(this._everything ? shown : this._chosen);
    const [one, other] = [shown.indexOf(id), shown.indexOf(this._choseLast ?? "")];
    let several = [id];
    if (id === "all") several = shown;
    else if (range && other >= 0)
      several = shown.slice(Math.min(one, other), Math.max(one, other) + 1);
    for (const each of several) {
      if (on) chosen.add(each);
      else chosen.delete(each);
    }
    this._chosen = chosen;
    this._everything = false;
    this._choseLast = id;
    this._draw();
  }

  /** The states of the list in which a job can be changed this way. @param {string} action */
  _changeable(action) {
    const { states } = this._filters;
    return CHANGEABLE[action].filter((state) => states.length === 0 || states.includes(state));
  }

  /** How many jobs of the list are in these states, when that is known. @param {string[]} states */
  _total(states) {
    const { states: listed, id, kind, error, error_code } = this._filters;
    const wanted = states.length > 0 ? states : STATES;
    const jobs = this._jobs ?? [];
    const { total, more } = this._found ?? { total: 0, more: true };
    if (!more && total === jobs.length) {
      return number(jobs.filter(({ state }) => wanted.includes(state)).length);
    }
    if ((listed.length > 0 ? listed : STATES).every((state) => wanted.includes(state))) {
      return more ? undefined : number(total);
    }
    const counts = wanted.map((state) => this._counts?.[state] ?? COUNTS_STOP_AT);
    const searches = id || kind || error || error_code;
    if (searches || counts.some((jobs) => jobs >= COUNTS_STOP_AT)) return undefined;
    return number(counts.reduce((sum, jobs) => sum + jobs, 0));
  }

  /** @param {string} action */
  _askMany(action) {
    const states = this._changeable(action);
    const picked = (this._jobs ?? []).filter(
      (job) => this._chosen.has(job.id) && CHANGEABLE[action].includes(job.state),
    );
    const total = this._everything ? this._total(states)?.replaceAll(",", "") : picked.length;
    const query = { ...this._query(), state: states };
    /** @type {Question} */
    const question = {
      action,
      periods: PERIODS,
      about: this._everything ? "This is about the whole list, not only the jobs shown." : "",
      many: new Many(
        this._everything
          ? every((place) => this._request("jobs", { query: { ...query, ...place } }))
          : these(picked),
        (jobs) => {
          const reason = question.reason?.trim();
          return this._request(`jobs/${action}`, { body: { jobs, reason } });
        },
        total === undefined ? undefined : Number(total),
      ),
    };
    this._question = question;
    this._draw();
    this._dialog.showModal();
  }

  /** @param {Question} question @param {Many} many */
  async _changeMany(question, many) {
    question.error = undefined;
    try {
      const running = many.run(() => this._draw());
      this._draw();
      await running;
    } catch (error) {
      if (!(error instanceof RequestError)) throw error;
      question.error = error.message;
    }
    if (many.finished) this._chooseNone();
    this._draw();
    await this.reload();
  }

  /** @param {string} text */
  async _copy(text) {
    const button = this._root.activeElement;
    let outcome = "Copied";
    try {
      await navigator.clipboard.writeText(text);
    } catch (error) {
      console.error("fairlane-ui could not use the clipboard", error);
      outcome = "Not copied";
    }
    if (!(button instanceof HTMLElement)) return;
    const label = (button.dataset.label ??= button.textContent ?? "");
    button.textContent = outcome;
    setTimeout(() => (button.textContent = label), 1_500);
  }

  /** What is shown now, as the address tells it. */
  _shown() {
    return {
      section: this._section,
      filters: this._filters,
      place: this._place,
      job: this._job?.id ?? this._wantedJob,
      schedule: this._schedule ? scheduleKey(this._schedule) : this._wantedSchedule,
    };
  }

  /** @param {boolean} place Whether the browser's back button returns to what was shown before. */
  _keepAddress(place) {
    if (!this._keepsAddress || !this.isConnected) return;
    const { href, pathname, search, hash } = write(new URL(location.href), this._shown());
    if (href === location.href) return;
    // Without the origin, because a login in the page's own address makes the browser refuse it.
    const address = pathname + search + hash;
    // An app's router keeps its own notes in the state.
    if (place) history.pushState(history.state, "", address);
    else history.replaceState(history.state, "", address);
  }

  /** Show what the address says. */
  _restore() {
    const { section, filters, place, job, schedule } = read(new URL(location.href));
    this._section = this._sections().find((each) => each === section) ?? "jobs";
    this._filters = filters;
    this._place = place;
    this._wantedJob = this._job?.id === job ? "" : job;
    this._wantedSchedule =
      this._schedule && scheduleKey(this._schedule) === schedule ? "" : schedule;
    if (!job || this._wantedJob) this._job = this._content = undefined;
    if (!schedule || this._wantedSchedule) this._schedule = undefined;
    this._reasons = this._message = undefined;
    this._activityAt = 0;
    this._filtering = true;
    this._chooseNone();
  }

  _wentBack = () => {
    const shown = write(new URL(location.href), this._shown()).href;
    if (shown === location.href) return;
    // An answer that is being carried out still has to tell how it went.
    if (!this._busy && !this._question?.many?.running) this._dropQuestion();
    this._restore();
    this.reload();
  };

  /** Open the job that the address names. It may be older than the list. */
  async _openWanted() {
    const id = this._wantedJob;
    const shown = this._jobs?.find((job) => job.id === id);
    if (shown) {
      this._wantedJob = "";
      return this._open(shown);
    }
    await this._try(async () => {
      const { jobs } = await this._request("jobs", { query: { ...this._scope(), id } });
      if (this._wantedJob !== id) return;
      // Only an answer ends the search, so the next load tries again after a failure.
      this._wantedJob = "";
      if (this._job) return;
      if (jobs.length === 0) {
        throw new RequestError(
          404,
          "The job in the address does not exist, or you may not see it.",
        );
      }
      this._open(jobs[0]);
    });
    this._keepAddress(false);
  }

  /** Open the schedule that the address names. The list has every schedule. */
  _openWantedSchedule() {
    const key = this._wantedSchedule;
    this._wantedSchedule = "";
    this._openSchedule(key);
    if (this._schedule) return;
    this._error = "The schedule in the address does not exist, or you may not see it.";
    this._keepAddress(false);
  }

  /** @param {string | undefined} id */
  async _openJob(id) {
    const job = this._jobs?.find((each) => each.id === id);
    if (job) await this._open(job);
  }

  /** @param {Job} job */
  async _open(job) {
    const place = !this._job;
    this._job = job;
    this._history = this._content = this._message = undefined;
    this._explanation = null;
    this._keepAddress(place);
    this._showDetail();
    await this._try(() => this._loadJob(job));
  }

  /** Open the job that somebody has just run. @param {Pick<Job, "id" | "tenant">} ran */
  async _showRun({ id, tenant }) {
    const message = this._message;
    await this._try(async () => {
      const { job } = await this._request("job", { query: { id, tenant } });
      await this._open(job);
      this._message = message;
    });
  }

  /** @param {string | undefined} key */
  async _openSchedule(key) {
    const schedule = this._schedules?.find((each) => scheduleKey(each) === key);
    if (!schedule) return;
    const place = !this._schedule;
    this._schedule = schedule;
    this._message = undefined;
    this._keepAddress(place);
    this._showDetail();
    await this._try(() => this._loadSchedule(schedule));
  }

  _showDetail() {
    this._allowed = [];
    this._draw();
    /** @type {HTMLElement | null} */ (this._root.querySelector(".detail"))?.focus({
      preventScroll: true,
    });
    // Where there is room for one of the two only, what is open takes the place of the list.
    if (!this._root.querySelector(".list")?.checkVisibility()) this.scrollIntoView();
  }

  _close() {
    const opener = this._root.querySelector("button.kind[aria-expanded=true]");
    this._job = this._schedule = this._content = this._message = undefined;
    this._keepAddress(false);
    this._draw();
    if (opener instanceof HTMLElement) opener.focus();
  }

  async _showContent() {
    const job = this._job;
    if (!job) return;
    await this._try(async () => {
      const content = await this._request("job/data", {
        query: { id: job.id, tenant: job.tenant },
      });
      if (this._job?.id === job.id) this._content = content;
    });
  }

  /** @param {DOMStringMap} about */
  _ask({ action = "" }) {
    this._question = { action, job: this._job, schedule: this._schedule, periods: PERIODS };
    this._chooseSchedule(this._schedule);
    this._draw();
    this._dialog.showModal();
  }

  /** Ask which schedule it is about first. @param {string} action */
  async _askAboutSchedules(action) {
    await this._try(async () => {
      const { schedules } = await this._request("schedules", { query: this._scope() });
      // By now the page may be gone, or ask about something else.
      if (!this.isConnected || this._question) return;
      this._schedules = schedules;
      this._question = { action, choices: schedules, periods: PERIODS };
      this._chooseSchedule(schedules[0]);
      this._draw();
      this._dialog.showModal();
    });
  }

  /** Fill in what is known about the schedule that a question is about. @param {Schedule | undefined} schedule */
  _chooseSchedule(schedule) {
    const question = this._question;
    if (!question || !schedule) return;
    question.schedule = schedule;
    if (!["add_schedule", "change_schedule"].includes(question.action)) return;
    if (!question.named) question.name = this._freeName(schedule);
    question.times ??= toTimes(schedule.rule, schedule.zone);
    this._checkTimes(question);
  }

  /** @param {Schedule} schedule */
  _freeName({ name, tenant, copy_of: original }) {
    const taken = new Set(
      this._schedules?.filter((each) => each.tenant === tenant).map((each) => each.name),
    );
    let next = 2;
    while (taken.has(`${original ?? name} ${next}`)) next += 1;
    return `${original ?? name} ${next}`;
  }

  /**
   * Take over what was typed into a question, so that it is still there after a failed request.
   * @param {Question} question @param {HTMLInputElement | HTMLSelectElement} input
   */
  _answered(question, { form, name: field, value }) {
    if (field === "reason") {
      question.reason = value;
      return;
    }
    if (question.action === "clean_up") {
      question.periods = { ...question.periods, [field]: value === "" ? null : Number(value) };
      // Other numbers of days need to be counted again.
      question.found = undefined;
      this._draw();
      return;
    }
    if (!question.schedule || !form) return;
    const said = new FormData(form);
    question.error = undefined;
    if (field === "schedule") {
      const chosen = question.choices?.find((each) => scheduleKey(each) === said.get("schedule"));
      this._chooseSchedule(chosen);
    } else if (field === "name") {
      const typed = said.get("name");
      question.name = typeof typed === "string" ? typed : "";
      question.named = question.name !== "";
    } else if (question.times) {
      const before = question.times;
      question.times = readTimes(before, said);
      // Somebody who turns to the rule starts from what the fields said.
      if (field === "often" && question.times.often === "rule") {
        question.times.rule = toRule(before) || before.rule;
      }
      // The runs are written in the zone, and half of its name is none.
      if (field === "zone") question.runs = undefined;
      clearTimeout(this._typing);
      this._typing = setTimeout(() => this._checkTimes(question), TYPING_PAUSE);
    }
    this._draw();
  }

  /** Let the server say when these times come next, or what is wrong with them. @param {Question} question */
  async _checkTimes(question) {
    const { schedule, times } = question;
    if (!schedule || !times) return;
    const rule = toRule(times);
    try {
      if (!rule || !times.zone) throw new RequestError(0, "Fill in every field.");
      const { runs } = await this._request("schedule/preview", {
        query: { name: schedule.name, tenant: schedule.tenant, rule, zone: times.zone },
      });
      if (question.times !== times) return;
      question.runs = runs;
      question.wrong = undefined;
    } catch (error) {
      if (!(error instanceof RequestError)) throw error;
      if (question.times !== times) return;
      question.wrong = error.message;
    }
    this._draw();
  }

  _closeQuestion() {
    if (this._question?.many?.running) return this._question.many.stop();
    this._question = undefined;
    this._dialog.close();
  }

  /** End the question without an answer, because what it is about is no longer shown. */
  _dropQuestion() {
    this._question?.many?.stop();
    this._question = undefined;
    this._dialog.close();
  }

  /** @param {Event} event */
  async _submitted(event) {
    event.preventDefault();
    const form = /** @type {HTMLFormElement} */ (event.target);
    if (form.dataset.submit !== "answer" || !this._question) return;
    const question = this._question;
    if (question.many) return this._changeMany(question, question.many);
    const said = Object.fromEntries(
      [...new FormData(form)].map(([name, value]) => [name, String(value).trim()]),
    );
    this._busy = true;
    question.error = undefined;
    this._draw();
    try {
      const message = await this._carryOut(question, said);
      if (message) {
        this._message = message;
        this._closeQuestion();
      }
    } catch (error) {
      if (!(error instanceof RequestError)) throw error;
      question.error = error.message;
    } finally {
      this._busy = false;
      this._draw();
    }
    if (this._question) return;
    const ran = this._ran;
    this._ran = undefined;
    if (ran && this._section === "jobs") await this._showRun(ran);
    const { _schedule: open } = this;
    if (open) await this._try(() => this._loadSchedule(open));
    await this.reload();
  }

  /**
   * Do what the dialog asked about. Without an answer the dialog stays open.
   * @param {Question} question @param {Record<string, string>} said
   */
  async _carryOut(question, said) {
    const { action, job, schedule } = question;
    if (action === "clean_up") return this._cleanUp(question);
    if (schedule && action !== "delete_schedule") return this._changeTimes(question, said);
    if (schedule) {
      await this._request("schedule", {
        method: "DELETE",
        query: { name: schedule.name, tenant: schedule.tenant },
      });
      this._schedule = undefined;
      return `Deleted the schedule ${schedule.name}.`;
    }
    if (!job) return undefined;
    if (action === "run_now") {
      const { job: now, summary } = await this._request("job/run-now", {
        query: { id: job.id, tenant: job.tenant },
        body: said,
      });
      this._job = now;
      return summary;
    }
    // Retry and resolve act on the job as it was shown, and are refused if it has changed.
    const { job: changed } = await this._request(`job/${action}`, {
      query: { id: job.id, tenant: job.tenant },
      body: { ...said, ...(action !== "cancel" && { generation: job.generation }) },
    });
    this._job = changed;
    if (action === "cancel" && changed.state === "running") return "The job was asked to stop.";
    if (action === "cancel" && changed.state === "uncertain") {
      return "The job was in a step that must not happen twice. Say what happened to it.";
    }
    return "Saved.";
  }

  /** Run a schedule once, change its times or add more. */
  async _changeTimes(
    /** @type {Question} */ { action, schedule, times, name },
    /** @type {Record<string, string>} */ { reason },
  ) {
    if (!schedule) return undefined;
    const query = { name: schedule.name, tenant: schedule.tenant };
    if (action === "run_schedule") {
      const { job_id: id } = await this._request("schedule/run", { query, body: { reason } });
      this._ran = { id, tenant: schedule.tenant };
      return `${schedule.name} was submitted to run once.`;
    }
    const adds = action === "add_schedule";
    const wanted = times && { rule: toRule(times), zone: times.zone };
    const { schedule: saved } = await this._request(`schedule/${adds ? "add" : "change"}`, {
      query,
      body: { ...wanted, ...(adds && { name: name?.trim() }) },
    });
    this._schedule = saved;
    return adds ? `Added ${saved.name}.` : "Saved the new times.";
  }

  /** Count first, and delete only after the numbers were seen. */
  async _cleanUp(/** @type {Question} */ question) {
    const { periods } = question;
    const seen = question.found !== undefined;
    const found = await this._request(seen ? "clean-up" : "clean-up/preview", {
      query: this._whose(),
      body: periods,
    });
    const text =
      `${number(found.succeeded + found.failed)} jobs, ${number(found.history)} entries of ` +
      `history and ${number(found.keys)} idempotency keys`;
    if (seen) return `Deleted ${text}.`;
    // Numbers that were changed since then have not been counted.
    if (question.periods === periods) question.found = `This deletes ${text}.`;
    return undefined;
  }

  /** @param {"pause" | "resume" | "restore"} change */
  async _changeSchedule(change) {
    const { name, tenant } = /** @type {Schedule} */ (this._schedule);
    await this._try(async () => {
      const query = { name, tenant };
      const { schedule } = await this._request(`schedule/${change}`, { method: "POST", query });
      this._schedule = schedule;
      this._message = undefined;
    });
    await this.reload();
  }

  /**
   * Do something that can fail, and say so on the page. Returns whether it failed.
   * @param {() => Promise<unknown>} work
   */
  async _try(work) {
    try {
      await work();
      this._error = undefined;
    } catch (error) {
      if (!(error instanceof RequestError)) throw error;
      this._error = error.message;
    }
    this._draw();
    return this._error !== undefined;
  }

  /** @param {Event} event */
  _typed(event) {
    const input = event.target;
    const isField = input instanceof HTMLInputElement || input instanceof HTMLSelectElement;
    if (this._question && isField) return this._answered(this._question, input);
    if (input instanceof HTMLSelectElement) return this._picked(input);
    if (!(input instanceof HTMLInputElement) || !(input.name in NO_FILTERS)) return;
    clearTimeout(this._typing);
    const isDate = input.type === "datetime-local";
    this._filters = {
      ...this._filters,
      // Somebody who changes one end of "yesterday" keeps the other.
      ...(isDate && { ...between(this._filters), time: "" }),
      [input.name]: isDate ? fromField(input.value) : input.value.trim(),
    };
    this._typing = setTimeout(() => this._filter({}), TYPING_PAUSE);
  }

  /** @param {HTMLSelectElement} list */
  _picked({ name, value }) {
    if (name === "rows") return this._turn({ page: 1, rows: Number(value) });
    if (name !== "order") return;
    const [key, dir] = value.split(":");
    return this._sort({ key, dir: dir === "asc" ? "asc" : "desc" });
  }

  /** @param {Event} event */
  _pressed(event) {
    if (!(event instanceof KeyboardEvent)) return;
    const target = /** @type {HTMLElement} */ (event.target);
    const times = event.key === "Escape" && target.closest("details[open]");
    if (times) {
      times.removeAttribute("open");
      times.querySelector("summary")?.focus();
      return;
    }
    if (event.key === "Escape" && (this._job || this._schedule) && !this._question) {
      this._close();
      return;
    }
    if (target.matches("button.kind") && this._move({ ArrowDown: 1, ArrowUp: -1 }[event.key])) {
      event.preventDefault();
      return;
    }
    const writes = target.matches("input:not([type=checkbox]), select, pre");
    if (!writes && !this._question) this._shortcut(event);
  }

  _goToFilters() {
    this._showsFilters = true;
    this._draw();
    /** @type {HTMLElement | null} */ (this._root.querySelector(".filters input"))?.focus();
  }

  /** On a page of its own the keys work wherever the focus is. */
  _pressedOutside = (/** @type {KeyboardEvent} */ event) => {
    if (event.target === document.body) this._shortcut(event);
  };

  /** @param {KeyboardEvent} event */
  _shortcut(event) {
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    const focused = this._root.activeElement?.closest("tr")?.querySelector("[data-choose]");
    switch (event.key) {
      case "/":
        this._goToFilters();
        break;
      case "j":
      case "k":
        this._move(event.key === "j" ? 1 : -1);
        break;
      case "n":
      case "p": {
        const name = event.key === "n" ? "Next page" : "Previous page";
        const turn = this._root.querySelector(`.pager [aria-label="${name}"]`);
        if (turn instanceof HTMLElement) turn.click();
        break;
      }
      case "x":
        if (focused instanceof HTMLElement) focused.click();
        break;
      case "r":
        this._do("reload", {});
        break;
      case "?":
        this._ask({ action: "keys" });
        break;
      default:
        return;
    }
    event.preventDefault();
  }

  /** Go to the next or the previous row, from the open one when none has the focus. */
  _move(/** @type {number | undefined} */ step) {
    if (!step) return false;
    const rows = /** @type {HTMLElement[]} */ ([...this._root.querySelectorAll("button.kind")]);
    const row = this._root.activeElement?.closest("tr")?.querySelector("button.kind");
    const from = rows.findIndex((each) => (row ? each === row : each.ariaExpanded === "true"));
    const next = from < 0 ? rows[0] : rows[from + step];
    next?.focus();
    next?.scrollIntoView({ block: "nearest" });
    return true;
  }
}

/**
 * A button of the head. A narrow page has room for its picture only.
 * @param {string} does @param {string} action @param {string} label @param {string} look @param {string} path
 */
const tool = (does, action, label, look, path) => html`
  <button
    type="button"
    class="tool ${look}"
    data-do="${does}"
    data-action="${action}"
    aria-label="${label}"
  >
    <svg viewBox="0 0 16 16" aria-hidden="true"><path d="${path}" /></svg>
    <span>${label}</span>
  </button>
`;

/** @param {View} view */
const frame = (view) => html`
  <header class="top">
    <slot name="brand"></slot>
    <nav class="tabs" aria-label="Fairlane">
      ${view.sections.map(
        (section) => html`
          <button
            type="button"
            data-do="openSection"
            data-section="${section}"
            ${view.section === section ? html`aria-current="page"` : ""}
          >
            ${section.charAt(0).toUpperCase() + section.slice(1)}
          </button>
        `,
      )}
    </nav>
    <p class="fresh">
      ${
        view.loadedAt &&
        html`<span class="age ${view.live ? "live" : ""}"
          >Updated ${at(new Date(view.loadedAt).toISOString(), "ago")}</span
        >`
      }
      <button
        type="button"
        class="icon keys-help"
        data-do="ask"
        data-action="keys"
        aria-label="Keys"
      >
        ?
      </button>
      <button type="button" class="icon" data-do="reload" aria-label="Reload">
        <svg viewBox="0 0 16 16" aria-hidden="true">
          <path d="M13 8a5 5 0 1 1-1.6-3.7M13 2.5V5h-2.5" />
        </svg>
      </button>
      ${
        view.section === "jobs" &&
        view.canRun &&
        tool("askAboutSchedules", "run_schedule", "Run a job…", "", "M5 3.5v9l7.5-4.5Z")
      }
      ${
        view.section === "schedules" &&
        view.canAdd &&
        tool("askAboutSchedules", "add_schedule", "Add times…", "", "M8 3.5v9M3.5 8h9")
      }
      ${
        view.section === "jobs" &&
        view.canCleanUp &&
        tool(
          "ask",
          "clean_up",
          "Clean up…",
          "quiet",
          "M3 4.5h10M6.5 4.5V3h3v1.5M4.5 4.5l.5 8.5h6l.5-8.5",
        )
      }
    </p>
  </header>
  ${view.error && html`<p class="notice bad" role="alert">${view.error}</p>`}
  ${
    view.message &&
    !(view.job || view.schedule) &&
    html`<p class="notice" role="status">${view.message}</p>`
  }
  <div class="content" data-key="${view.section}">
    ${view.section === "jobs" && jobsView(view)}
    ${view.section === "schedules" && schedulesView(view)}
    ${view.section === "workers" && workersView(view)}
  </div>
`;

if (globalThis.customElements && !customElements.get("fairlane-ui")) {
  customElements.define("fairlane-ui", FairlaneUi);
}
