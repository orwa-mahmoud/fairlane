/** Requests to the API that Fairlane adds to the app. */

/**
 * @typedef {object} Job
 * @property {string} id
 * @property {number} sequence
 * @property {string | null} tenant
 * @property {string | null} owner
 * @property {string} kind
 * @property {string} state
 * @property {string} lane
 * @property {number} priority
 * @property {number} attempts
 * @property {number} attempt_limit
 * @property {number} generation
 * @property {string | null} worker
 * @property {string | null} worker_lost_at Set while no worker has taken over from one that is gone.
 * @property {boolean} cancel_requested
 * @property {string | null} ordering_key
 * @property {string | null} idempotency_key
 * @property {string | null} correlation_id
 * @property {string} created_at
 * @property {string} due_at
 * @property {string | null} started_at
 * @property {string | null} finished_at
 * @property {{ percent: number | null, text: string | null, text_hidden?: boolean } | null} progress
 * @property {string | null} error
 * @property {boolean} [error_hidden] The text of the error is hidden. The type stays in ``error``.
 * @property {string | null} error_code Null for an error from before 0.2.0.
 */

/**
 * @typedef {object} Entry
 * @property {string} at
 * @property {string} event
 * @property {number} attempt
 * @property {string} actor
 * @property {string | null} note
 * @property {boolean} [note_hidden] The text of the error is hidden. The type stays in ``note``.
 * @property {string | null} started_at
 */

/**
 * @typedef {object} Content
 * @property {unknown} payload
 * @property {unknown} result
 * @property {{ attempt: number, at: string, message: string }[]} error_messages
 */

/**
 * @typedef {object} Schedule
 * @property {string} name
 * @property {string | null} tenant
 * @property {string | null} owner
 * @property {string} kind
 * @property {string} rule
 * @property {string} zone
 * @property {string | null} app_rule The app's own rule, while an operator's is in force.
 * @property {string | null} app_zone
 * @property {string | null} copy_of The schedule that an operator added this one to.
 * @property {string} missed
 * @property {boolean} paused
 * @property {string | null} next_run_at
 */

/**
 * What the mode of a worker counts: jobs, or CPU and memory.
 * @typedef {{ tasks?: number, cpu_millicores?: number, memory_mib?: number }} Amounts
 */

/**
 * What a worker's jobs hold in one lane, what is always free for it, and the most it may use.
 * @typedef {{ name: string, used: Amounts, kept: Amounts, most: Amounts | null }} LaneLoad
 */

/**
 * The memory really in use on the server of a worker. Above a percent it starts nothing new.
 * @typedef {{ used_mib: number | null, total_mib: number, pause_above: number, paused: boolean }} MemoryInUse
 */

/**
 * @typedef {object} Worker
 * @property {string} name
 * @property {"fifo" | "weighted"} mode
 * @property {string} health
 * @property {number} running
 * @property {Amounts} used
 * @property {Amounts} usable
 * @property {LaneLoad[]} lanes
 * @property {{ used: Amounts, most: Amounts | null }} compute
 * @property {MemoryInUse | null} memory_in_use Null when the worker does not look at it.
 * @property {string} seen_at
 */

/** An answer that is not the wanted one, in words for the person at the screen. */
export class RequestError extends Error {
  /** @param {number} status @param {string} message */
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

const UNREACHABLE = "The server cannot be reached.";

/** @type {Record<number, string>} */
const MEANINGS = {
  401: "Your login has ended. Log in again and reload the page.",
  403: "You are not allowed to do this.",
  404: "Fairlane does not answer at this address.",
};

/**
 * @typedef {object} Login How the app says who the user is.
 * @property {() => HeadersInit | Promise<HeadersInit>} headers
 * @property {RequestCredentials} credentials
 */

/**
 * Read JSON. A whole number that JavaScript would round, such as an id of 64 bits, stays as it was
 * sent when it is written again.
 * @param {string} text
 */
function parse(text) {
  // Older browsers know neither the source of a number nor how to write it as it is.
  const { rawJSON } = /** @type {{ rawJSON?: (source: string) => unknown }} */ (JSON);
  return JSON.parse(text, (_name, value, /** @type {{ source?: string }} */ { source } = {}) =>
    rawJSON && source && Number.isInteger(value) && !Number.isSafeInteger(value)
      ? rawJSON(source)
      : value,
  );
}

/** @param {Response} response @returns {Promise<any>} The document, or null when it is not JSON. */
const read = (response) =>
  response
    .text()
    .then(parse)
    .catch(() => null);

/** @typedef {string | number | boolean | null | undefined} Plain */

/**
 * @typedef {object} Options
 * @property {string} [method]
 * @property {Record<string, Plain | Plain[]>} [query] Null, undefined and empty values are left out.
 * @property {object} [body]
 * @property {AbortSignal} [signal]
 */

/** @param {string} base Where the app has mounted Fairlane. @param {Login} login */
export function connect(base, { headers, credentials }) {
  let root = base;
  while (root.endsWith("/")) root = root.slice(0, -1);
  /** The app may have to ask its server for a login, which can fail as any request can. */
  async function login() {
    try {
      return new Headers(await headers());
    } catch (error) {
      console.error("fairlane-ui could not read the headers of the app", error);
      throw new RequestError(0, "Your login could not be read.");
    }
  }

  /** @param {string} accept @param {string} path @param {Options} options */
  async function send(accept, path, { query = {}, body, method, signal }) {
    const address = new URL(`${root}/api/${path}`, document.baseURI);
    // The browser sends the login of the page's own address, and refuses one inside a request's.
    address.username = address.password = "";
    for (const [name, value] of Object.entries(query)) {
      for (const each of [value].flat()) {
        if (each !== undefined && each !== null && each !== "")
          address.searchParams.append(name, String(each));
      }
    }
    const sent = await login();
    sent.set("Accept", accept);
    if (body) sent.set("Content-Type", "application/json");
    try {
      return await fetch(address, {
        method: method ?? (body ? "POST" : "GET"),
        headers: sent,
        credentials,
        body: body && JSON.stringify(body),
        signal,
      });
    } catch (error) {
      if (signal?.aborted) throw error;
      throw new RequestError(0, UNREACHABLE);
    }
  }

  return {
    /** @param {string} path @param {Options} [options] */
    async request(path, options = {}) {
      const response = await send("application/json", path, options);
      const answer = await read(response);
      if (response.ok && answer !== null) return answer;
      throw refusal(response, answer);
    },

    /**
     * Read a stream of server-sent events until it ends. The browser's own ``EventSource`` cannot
     * send the login of an app that uses a header.
     * @param {string} path
     * @param {(message: boolean) => void} heard Gets false for a mere sign of life.
     * @param {Options} options
     */
    async follow(path, heard, options) {
      const response = await send("text/event-stream", path, options);
      const type = response.headers.get("Content-Type") ?? "";
      if (!response.ok || !response.body || !type.startsWith("text/event-stream")) {
        throw refusal(response, await read(response));
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let text = "";
      while (true) {
        const { done, value } = await reader.read().catch(() => {
          throw new RequestError(0, UNREACHABLE);
        });
        if (done) return;
        const parts = (text + decoder.decode(value, { stream: true })).split("\n\n");
        text = parts.pop() ?? "";
        for (const part of parts) heard(part.startsWith("data:"));
      }
    },
  };
}

/** @param {Response} response @param {{ error?: unknown } | null} answer */
function refusal({ status, redirected }, answer) {
  // A guard may send the user to a login, whose page then comes in place of the answer.
  if (redirected && answer === null) return new RequestError(401, MEANINGS[401]);
  const said = answer?.error;
  return new RequestError(
    status,
    typeof said === "string"
      ? said
      : (MEANINGS[status] ?? "The server could not answer. Try again."),
  );
}
