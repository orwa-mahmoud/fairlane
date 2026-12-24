/** The frame of the page: its sections, its tools and its messages. */

import { at } from "./format.js";
import { html } from "./html.js";
import { jobsView } from "./jobs.js";
import { schedulesView, workersView } from "./others.js";

/** @typedef {import("./fairlane-ui.js").View} View */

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

/** What surrounds the lists: the sections, the tools and what the page has to say. @param {View} view */
export const frame = (view) => html`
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
