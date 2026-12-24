/** Runs or cancels many jobs, a hundred at a time, and remembers how each one ended. */

/** @typedef {import("./api.js").Job} Job */
/** @typedef {Pick<Job, "id" | "tenant" | "generation">} Chosen */
/** @typedef {{ id: string, state: string | null, error: string | null }} Ended */

/** The most jobs that one request may change. */
const AT_ONCE = 100;
const LISTED_AT_ONCE = 500;

/** In which states a job can be changed this way. @type {Record<string, string[]>} */
export const CHANGEABLE = {
  retry: ["failed"],
  cancel: ["scheduled", "waiting", "running", "retrying"],
};

/** @typedef {() => Promise<{ jobs: Chosen[], last: boolean }>} Take Returns the next jobs. */

/** Jobs that are known already. @param {Chosen[]} jobs @returns {Take} */
export const these = (jobs) => async () => ({ jobs, last: true });

/**
 * Every job of a list, from its newest to its oldest. A job that is run again and fails once more
 * is above the place that was reached, so it is not run a third time.
 * @param {(query: { before?: number, limit: number }) => Promise<{ jobs: Job[], next_before: number | null }>} list
 * @returns {Take}
 */
export function every(list) {
  /** @type {number | undefined} */
  let before;
  return async () => {
    const { jobs, next_before: next } = await list({ before, limit: LISTED_AT_ONCE });
    before = next ?? undefined;
    return { jobs, last: next === null };
  };
}

export class Many {
  /** @type {Map<string, number>} */
  refused = new Map();
  changed = 0;
  finished = false;
  running = false;
  _stopped = false;
  /** Jobs that were listed and not yet changed. @type {Chosen[]} */
  _left = [];
  _last = false;

  /**
   * @param {Take} take
   * @param {(jobs: Chosen[]) => Promise<{ jobs: Ended[] }>} change
   * @param {number | undefined} total How many there are, when that is known.
   */
  constructor(take, change, total) {
    this._take = take;
    this._change = change;
    this.total = total;
  }

  get done() {
    let refused = 0;
    for (const jobs of this.refused.values()) refused += jobs;
    return this.changed + refused;
  }

  stop() {
    this._stopped = true;
  }

  /** @param {Ended[]} jobs */
  _count(jobs) {
    for (const { error } of jobs) {
      if (error === null) this.changed += 1;
      else this.refused.set(error, (this.refused.get(error) ?? 0) + 1);
    }
  }

  /** Go on until all are done, somebody stops it or a request fails. @param {() => void} tell */
  async run(tell) {
    this.running = true;
    this._stopped = false;
    try {
      while (!this.finished && !this._stopped) {
        if (this._left.length === 0 && !this._last) {
          const { jobs, last } = await this._take();
          this._left = jobs.map(({ id, tenant, generation }) => ({ id, tenant, generation }));
          this._last = last;
        }
        if (this._left.length > 0) {
          const { jobs } = await this._change(this._left.slice(0, AT_ONCE));
          // The answer is shorter when the database failed half way.
          this._left = this._left.slice(jobs.length);
          this._count(jobs);
        }
        this.finished = this._last && this._left.length === 0;
        tell();
      }
    } finally {
      this.running = false;
    }
  }
}
