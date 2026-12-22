/** The <fairlane-ui> element: loads what is shown, and does what is clicked. */

import { RequestError, connect } from "./api.js";
import { dialogView } from "./dialogs.js";
import { ago, number } from "./format.js";
import { html, update } from "./html.js";
import { jobView } from "./job.js";
import { jobsView } from "./jobs.js";
import { Live } from "./live.js";
import { scheduleKey, schedulesView, workersView } from "./others.js";
import { STYLE } from "./style.js";

/** @typedef {import("./api.js").Job} Job */
/** @typedef {import("./api.js").Schedule} Schedule */

/**
 * @typedef {object} Question What the open dialog asks about.
 * @property {string} action
 * @property {Job} [job]
 * @property {Schedule} [schedule]
 * @property {Record<string, number | null>} periods
 * @property {string} [found]
 * @property {string} [error]
 */

/** @typedef {ReturnType<FairlaneUi["_view"]>} View */

const PAGE = 50;
/** The most jobs that one request returns. */
const LARGEST_REQUEST = 500;
const COUNTS_STOP_AT = 10_000;
const TYPING_PAUSE = 300;
/** How long the page waits before it asks again, while jobs run and while none do. */
const BUSY_PAUSE = 3_000;
const QUIET_PAUSE = 15_000;
/** Days after which finished work may go, as in Python's ``Retention``. */
const PERIODS = { succeeded_days: 7, failed_days: 30, history_days: 30, key_days: 30 };
/** Answers after which asking again is of no use. */
const REFUSED = [401, 403];
/** Answers about a job or a schedule that is no longer there for this user. */
const GONE = [403, 404];
/** @typedef {"jobs" | "schedules" | "workers"} Section */
const NO_FILTERS = { states: /** @type {string[]} */ ([]), job: "", kind: "", tenant: "", owner: "" };

/** A server that renders the app's pages imports this file too, and has no elements. */
const Element = globalThis.HTMLElement ?? /** @type {typeof HTMLElement} */ (class {});

/** @type {CSSStyleSheet | undefined} */
let sheet;

export class FairlaneUi extends Element {
  static observedAttributes = ["api", "tenant", "owner"];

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
  _more = false;
  /** How many jobs the list may hold. */
  _wanted = PAGE;
  /** The filters that the list was loaded with. @type {string | undefined} */
  _listed;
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
  /** @type {{ payload: unknown, result: unknown } | undefined} */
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
    load: () => this.reload(),
    streamed: () => this._section === "jobs",
    pause: () => (this._section === "jobs" && this._counts?.running ? BUSY_PAUSE : QUIET_PAUSE),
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
  }

  get _main() {
    return /** @type {HTMLElement} */ (this._root.querySelector("main"));
  }

  get _dialog() {
    return /** @type {HTMLDialogElement} */ (this._root.querySelector("dialog"));
  }

  connectedCallback() {
    this._clock = setInterval(() => this._draw(), 1000);
    this._live.attach();
    this.reload();
  }

  disconnectedCallback() {
    clearInterval(this._clock);
    clearTimeout(this._typing);
    this._loading?.abort();
    this._live.detach();
  }

  attributeChangedCallback() {
    this._wanted = PAGE;
    this._listed = undefined;
    this._jobs = this._counts = this._schedules = this._workers = this._askedAbout = undefined;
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
    try {
      await this._load(loading.signal);
      if (loading.signal.aborted) return;
      this._loadError = undefined;
      this._loadedAt = Date.now();
      this._live.loaded(this._mode, JSON.stringify(this._scope()));
    } catch (error) {
      if (loading.signal.aborted) return;
      if (!(error instanceof RequestError)) throw error;
      this._live.failed(REFUSED.includes(error.status));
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

  _connection() {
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
      return;
    }
    const { states, kind, job } = this._filters;
    const limit = Math.min(LARGEST_REQUEST, this._wanted);
    const [list, counts] = await Promise.all([
      this._request("jobs", { query: { ...scope, state: states, kind, id: job, limit }, signal }),
      this._request("counts", { query: { ...scope, stop_at: COUNTS_STOP_AT }, signal }),
      this._job && this._refresh(this._loadJob(this._job, signal)),
      this._loadActions(scope, signal),
    ]);
    this._list(list, JSON.stringify({ ...scope, states, kind, job }));
    this._counts = counts.counts;
  }

  /**
   * Show the newest jobs. Older ones that were asked for stay below them.
   * @param {{ jobs: Job[], next_before: number | null }} list @param {string} filters
   */
  _list({ jobs, next_before: next }, filters) {
    const last = jobs.at(-1);
    const older =
      next !== null && last && this._listed === filters
        ? (this._jobs ?? []).filter((job) => job.sequence < last.sequence)
        : [];
    const kept = older.slice(0, this._wanted - jobs.length);
    this._more = kept.length > 0 ? this._more || kept.length < older.length : next !== null;
    this._jobs = [...jobs, ...kept];
    this._listed = filters;
    this._see(jobs);
  }

  /** What is open can be deleted meanwhile. The page then goes on without it. */
  async _refresh(/** @type {Promise<void>} */ loading) {
    const { _job: job, _schedule: schedule } = this;
    try {
      await loading;
    } catch (error) {
      if (!(error instanceof RequestError) || !GONE.includes(error.status)) throw error;
      if (this._job !== job || this._schedule !== schedule) return;
      this._job = this._schedule = this._content = undefined;
      this._message = error.message;
    }
  }

  /** @param {Pick<Job, "id" | "tenant">} job @param {AbortSignal} [signal] */
  async _loadJob({ id, tenant }, signal) {
    const answer = await this._request("job", { query: { id, tenant }, signal });
    if (this._job?.id !== id) return;
    const content =
      this._content && this._job.state !== answer.job.state && answer.actions.includes("view_data")
        ? await this._request("job/data", { query: { id, tenant }, signal })
        : this._content;
    if (this._job?.id !== id) return;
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
  _scope() {
    const tenant = this.getAttribute("tenant") ?? this._filters.tenant;
    return {
      ...(tenant ? { tenant } : { all_tenants: true }),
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
    }
  }

  _view() {
    return {
      section: this._section,
      sections: this._sections(),
      filters: this._filters,
      filtered: Object.values(this._filters).some((value) => value.length > 0),
      shows: {
        tenant: this._shows.tenant && !this.hasAttribute("tenant"),
        owner: this._shows.owner && !this.hasAttribute("owner"),
      },
      jobs: this._jobs,
      more: this._more,
      counts: this._counts,
      countsStopAt: COUNTS_STOP_AT,
      schedules: this._schedules,
      workers: this._workers,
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
    const target = /** @type {Element} */ (event.target).closest("[data-do]");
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
      case "clearFilters":
        return this._filter(NO_FILTERS);
      case "loadMore":
        return this._loadMore();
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
      case "closeQuestion":
        return this._closeQuestion();
      case "pause":
      case "resume":
        return this._changeSchedule(name);
    }
  }

  /** @param {Partial<typeof NO_FILTERS>} change */
  _filter(change) {
    this._filters = { ...this._filters, ...change };
    this._wanted = PAGE;
    this._jobs = this._jobs?.slice(0, PAGE);
    this._draw();
    return this.reload();
  }

  async _loadMore() {
    const last = this._jobs?.at(-1);
    const listed = this._listed;
    if (!last) return;
    this._wanted = (this._jobs?.length ?? 0) + PAGE;
    await this._try(async () => {
      const { states, kind, job } = this._filters;
      const query = { ...this._scope(), state: states, kind, id: job };
      const list = await this._request("jobs", {
        query: { ...query, before: last.sequence, limit: PAGE },
      });
      // Meanwhile the page may have loaded other jobs, or some of these.
      if (this._listed !== listed) return;
      const shown = this._jobs ?? [];
      const oldest = shown.at(-1)?.sequence ?? last.sequence;
      const older = list.jobs.filter((/** @type {Job} */ each) => each.sequence < oldest);
      this._jobs = [...shown, ...older];
      this._more = list.next_before !== null;
      this._see(list.jobs);
    });
  }

  /** @param {string | undefined} id */
  async _openJob(id) {
    const job = this._jobs?.find((each) => each.id === id);
    if (!job) return;
    this._job = job;
    this._history = this._content = this._message = undefined;
    this._explanation = null;
    this._showDetail();
    await this._try(() => this._loadJob(job));
  }

  /** @param {string | undefined} key */
  async _openSchedule(key) {
    const schedule = this._schedules?.find((each) => scheduleKey(each) === key);
    if (!schedule) return;
    this._schedule = schedule;
    this._message = undefined;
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
    this._draw();
    this._dialog.showModal();
  }

  _closeQuestion() {
    this._question = undefined;
    this._dialog.close();
  }

  /** @param {Event} event */
  async _submitted(event) {
    event.preventDefault();
    const form = /** @type {HTMLFormElement} */ (event.target);
    if (form.dataset.submit !== "answer" || !this._question) return;
    const question = this._question;
    const said = Object.fromEntries(new FormData(form));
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
    if (!this._question) await this.reload();
  }

  /**
   * Do what the dialog asked about. Without an answer the dialog stays open.
   * @param {Question} question @param {Record<string, FormDataEntryValue>} said
   */
  async _carryOut(question, said) {
    const { action, job, schedule } = question;
    if (action === "clean_up") return this._cleanUp(question, said);
    if (schedule) {
      await this._request("schedule", {
        method: "DELETE",
        query: { name: schedule.name, tenant: schedule.tenant },
      });
      this._schedule = undefined;
      return `Deleted the schedule ${schedule.name}.`;
    }
    if (!job) return undefined;
    // Retry and resolve act on the job as it was shown, and are refused if it has changed.
    const { job: changed } = await this._request(`job/${action}`, {
      query: { id: job.id, tenant: job.tenant },
      body: { ...said, ...(action !== "cancel" && { generation: job.generation }) },
    });
    this._job = changed;
    if (action === "cancel" && changed.state === "running") return "The job was asked to stop.";
    return `Saved. The job is ${changed.state} now.`;
  }

  /** Count first, and delete only after the numbers were seen. */
  async _cleanUp(
    /** @type {Question} */ question,
    /** @type {Record<string, FormDataEntryValue>} */ said,
  ) {
    const periods = Object.fromEntries(
      Object.entries(said).map(([name, days]) => [name, days === "" ? null : Number(days)]),
    );
    const seen =
      question.found !== undefined &&
      Object.entries(periods).every(([name, days]) => question.periods[name] === days);
    const { owner: _, ...query } = this._scope();
    const found = await this._request(seen ? "clean-up" : "clean-up/preview", {
      query,
      body: periods,
    });
    const text =
      `${number(found.succeeded + found.failed)} jobs, ${number(found.history)} entries of ` +
      `history and ${number(found.keys)} idempotency keys`;
    if (seen) return `Deleted ${text}.`;
    question.periods = periods;
    question.found = `This deletes ${text}.`;
    return undefined;
  }

  /** @param {"pause" | "resume"} change */
  async _changeSchedule(change) {
    const { name, tenant } = /** @type {Schedule} */ (this._schedule);
    await this._try(async () => {
      const query = { name, tenant };
      const { schedule } = await this._request(`schedule/${change}`, { method: "POST", query });
      this._schedule = schedule;
    });
    await this.reload();
  }

  /** Do something that can fail, and say so on the page. @param {() => Promise<unknown>} work */
  async _try(work) {
    try {
      await work();
      this._error = undefined;
    } catch (error) {
      if (!(error instanceof RequestError)) throw error;
      this._error = error.message;
    }
    this._draw();
  }

  /** @param {Event} event */
  _typed(event) {
    const input = event.target;
    if (!(input instanceof HTMLInputElement)) return;
    if (this._question) {
      // Other numbers of days need to be counted again.
      if (this._question.action === "clean_up") this._question.found = undefined;
      return;
    }
    clearTimeout(this._typing);
    this._filters = { ...this._filters, [input.name]: input.value.trim() };
    this._typing = setTimeout(() => this._filter({}), TYPING_PAUSE);
  }

  /** @param {Event} event */
  _pressed(event) {
    if (!(event instanceof KeyboardEvent)) return;
    const target = /** @type {HTMLElement} */ (event.target);
    if (event.key === "Escape" && (this._job || this._schedule) && !this._question) {
      this._close();
      return;
    }
    const step = { ArrowDown: 1, ArrowUp: -1 }[event.key];
    if (!step || !target.matches("button.kind")) return;
    const kinds = /** @type {HTMLElement[]} */ ([...this._root.querySelectorAll("button.kind")]);
    kinds[kinds.indexOf(target) + step]?.focus();
    event.preventDefault();
  }
}

/** @param {View} view */
const frame = (view) => html`
  <div class="top">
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
      ${view.loadedAt &&
      html`<span class="age">Updated ${ago(new Date(view.loadedAt).toISOString(), view.now)}</span>`}
      <button type="button" class="icon" data-do="reload" aria-label="Reload">
        <svg viewBox="0 0 16 16" aria-hidden="true">
          <path d="M13 8a5 5 0 1 1-1.6-3.7M13 2.5V5h-2.5" />
        </svg>
      </button>
      ${view.section === "jobs" &&
      view.canCleanUp &&
      html`<button type="button" class="quiet" data-do="ask" data-action="clean_up">
        Clean up…
      </button>`}
    </p>
  </div>
  ${view.error && html`<p class="notice bad" role="alert">${view.error}</p>`}
  ${view.message &&
  !(view.job || view.schedule) &&
  html`<p class="notice" role="status">${view.message}</p>`}
  <div data-key="${view.section}">
    ${view.section === "jobs" && jobsView(view)}
    ${view.section === "schedules" && schedulesView(view)}
    ${view.section === "workers" && workersView(view)}
  </div>
`;

if (globalThis.customElements && !customElements.get("fairlane-ui")) {
  customElements.define("fairlane-ui", FairlaneUi);
}
