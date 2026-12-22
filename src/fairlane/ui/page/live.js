/** Keeps an open page up to date: over a stream, by asking again, or not at all. */

import { RequestError } from "./api.js";

/** After a change is loaded, the next one waits this long, however many there are. */
const BETWEEN_CHANGES = 2_000;
/** Pages that hear of a change together do not all ask at the same moment. */
const SPREAD = 300;
/** The server says something every 25 seconds. After this silence the stream counts as broken. */
const LONGEST_SILENCE = 60_000;
/** A stream that lasted this long worked, so the next one is opened without a long wait. */
const LASTED = 30_000;
const FIRST_WAIT = 2_000;
const LONGEST_WAIT = 60_000;

/** A wait that grows with each failure in a row. @param {number} failures */
const grown = (failures) =>
  Math.min(LONGEST_WAIT, FIRST_WAIT * 2 ** Math.max(0, failures - 1)) * (0.5 + Math.random() / 2);

/**
 * @typedef {object} Page What the page does for its live updates.
 * @property {() => unknown} load Load again what is shown.
 * @property {() => boolean} streamed Whether the stream tells about what is shown.
 * @property {() => number} pause How long to wait before asking again without a stream.
 * @property {(heard: (changed: boolean) => void, signal: AbortSignal) => Promise<void>} follow
 *   Open the stream, and return when it ends.
 */

export class Live {
  /** @type {"sse" | "poll" | "off"} */
  _mode = "off";
  _attached = false;
  /** The server has refused to show the work, so nothing is asked until somebody reloads. */
  _refused = false;
  _loading = false;
  _loadedAt = 0;
  _failures = 0;
  /** Something changed after the last load began. */
  _changed = false;
  /** The tenant and the owner that the stream is about. @type {string | undefined} */
  _about;
  /** @type {AbortController | undefined} */
  _stream;
  /** The open stream has said something, so there is no need to ask. */
  _streaming = false;
  _breaks = 0;
  /** @type {ReturnType<typeof setTimeout> | undefined} */
  _next;
  /** @type {ReturnType<typeof setTimeout> | undefined} */
  _reopening;
  /** @type {ReturnType<typeof setTimeout> | undefined} */
  _silence;

  /** @param {Page} page */
  constructor(page) {
    this._page = page;
  }

  /** Whether the page loads again without being told to. */
  get active() {
    return this._mode !== "off" && this._attached && !this._refused && !document.hidden;
  }

  attach() {
    this._attached = true;
    document.addEventListener("visibilitychange", this._seen);
  }

  detach() {
    this._attached = this._loading = false;
    document.removeEventListener("visibilitychange", this._seen);
    this._rest();
  }

  /** A load has begun, whoever asked for it. */
  loading() {
    clearTimeout(this._next);
    this._loading = true;
    this._changed = false;
  }

  /** @param {"sse" | "poll" | "off"} mode @param {string} about */
  loaded(mode, about) {
    if (mode !== this._mode || about !== this._about) this._rest();
    this._mode = mode;
    this._about = about;
    this._refused = false;
    this._failures = 0;
    this._ended();
  }

  /** @param {boolean} refused */
  failed(refused) {
    this._refused = refused;
    this._failures += 1;
    if (refused) this._rest();
    this._ended();
  }

  _ended() {
    this._loading = false;
    this._loadedAt = Date.now();
    this._plan();
  }

  /** A hidden page asks nothing and holds no connection. It catches up when it is seen again. */
  _seen = () => {
    if (!this.active) this._rest();
    else if (!this._loading) this._page.load();
  };

  _rest() {
    clearTimeout(this._next);
    clearTimeout(this._reopening);
    clearTimeout(this._silence);
    const stream = this._stream;
    this._stream = this._reopening = undefined;
    this._streaming = false;
    this._breaks = 0;
    stream?.abort();
  }

  /** Decide when to load next. */
  _plan() {
    clearTimeout(this._next);
    if (this._loading || !this.active) return;
    if (this._mode === "sse" && !this._stream && this._reopening === undefined) this._open();
    const wait = this._wait();
    if (wait !== undefined) this._next = setTimeout(() => this._page.load(), wait);
  }

  /** How long to wait, counted from the last load, so that nothing can put it off for ever. */
  _wait() {
    const wait = this._pause();
    return wait === undefined ? undefined : Math.max(0, this._loadedAt + wait - Date.now());
  }

  _pause() {
    if (this._failures > 0) return grown(this._failures);
    if (!this._streaming || !this._page.streamed()) return this._page.pause();
    return this._changed ? BETWEEN_CHANGES + Math.random() * SPREAD : undefined;
  }

  async _open() {
    const stream = new AbortController();
    const openedAt = Date.now();
    this._stream = stream;
    const listen = () => {
      clearTimeout(this._silence);
      this._silence = setTimeout(() => stream.abort(), LONGEST_SILENCE);
    };
    listen();
    try {
      await this._page.follow((changed) => {
        if (this._stream !== stream) return;
        listen();
        if (!changed) return;
        this._streaming = this._changed = true;
        this._plan();
      }, stream.signal);
    } catch (error) {
      if (!stream.signal.aborted && !(error instanceof RequestError)) throw error;
    }
    if (this._stream !== stream) return;
    clearTimeout(this._silence);
    this._stream = undefined;
    this._streaming = false;
    this._breaks = Date.now() - openedAt < LASTED ? this._breaks + 1 : 0;
    this._reopening = setTimeout(() => {
      this._reopening = undefined;
      this._plan();
    }, grown(this._breaks));
    this._plan();
  }
}
