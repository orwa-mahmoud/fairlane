/** The look. An app changes it with the custom properties at the top. */

export const STYLE = `
:host {
  --_font: var(--fairlane-font, system-ui, sans-serif);
  --_mono: var(--fairlane-mono, ui-monospace, "SF Mono", Menlo, Consolas, monospace);
  --_page: var(--fairlane-background, light-dark(#ffffff, #0c1512));
  --_ink: var(--fairlane-text, light-dark(#13211b, #e6eeea));
  --_accent: var(--fairlane-accent, light-dark(#0a6848, #6ad3a7));
  --_on-accent: var(--fairlane-on-accent, light-dark(#ffffff, #07130e));
  --_quiet: color-mix(in oklab, var(--_ink) 66%, var(--_page));
  --_line: color-mix(in oklab, var(--_ink) 13%, var(--_page));
  --_edge: color-mix(in oklab, var(--_ink) 52%, var(--_page));
  --_wash: color-mix(in oklab, var(--_ink) 4%, var(--_page));
  --_chosen: color-mix(in oklab, var(--_accent) 11%, var(--_page));
  --_bad: light-dark(#b3261e, #ff9a8f);
  --_care: light-dark(#875200, #f0bd62);
  --_radius: var(--fairlane-radius, 6px);

  display: block;
  container: fairlane / inline-size;
  background: var(--_page);
  color: var(--_ink);
  font: 400 0.875rem/1.45 var(--_font);
  font-variant-numeric: tabular-nums;
  overflow-wrap: anywhere;
}
:host([theme="light"]) { color-scheme: light; }
:host([theme="dark"]) { color-scheme: dark; }
:host([hidden]) { display: none; }

*, ::before, ::after { box-sizing: border-box; }
h2, h3, p, ol, dl, dd, pre, fieldset { margin: 0; padding: 0; border: 0; }
h2 { font-size: 1.125rem; line-height: 1.3; font-weight: 650; letter-spacing: -0.01em; }
h3 { font-size: 0.875rem; font-weight: 650; }
i { color: var(--_quiet); font-style: normal; }
code, pre { font-family: var(--_mono); font-size: 0.8125rem; }
svg { width: 1em; height: 1em; fill: none; stroke: currentColor; stroke-width: 1.5;
  stroke-linecap: round; stroke-linejoin: round; }
.hidden { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
:focus-visible { outline: 2px solid var(--_accent); outline-offset: 2px; }

button, input { font: inherit; color: inherit; border-radius: var(--_radius); }
button { min-height: 2.125rem; padding: 0.3rem 0.8rem; border: 1px solid var(--_edge);
  background: none; font-weight: 550; cursor: pointer; }
button:hover { background: var(--_wash); }
button:disabled { opacity: 0.45; cursor: default; }
button.primary { border-color: var(--_accent); background: var(--_accent); color: var(--_on-accent); }
button.danger { border-color: var(--_bad); background: var(--_bad); color: var(--_page); }
button:is(.primary, .danger):hover { filter: brightness(1.08); }
button.quiet { border-color: transparent; color: var(--_accent); }
button.icon { padding: 0; width: 2.125rem; border-color: transparent; font-size: 1.125rem;
  display: inline-grid; place-items: center; flex: none; }
input { min-height: 2.125rem; width: 100%; padding: 0.3rem 0.6rem; border: 1px solid var(--_edge);
  background: var(--_page); }
input[type="radio"] { flex: none; width: 1.1rem; height: 1.1rem; min-height: 0; margin: 0.15rem 0 0; accent-color: var(--_accent); }
label > span { font-size: 0.8125rem; color: var(--_quiet); }

/* Top: where you are, and how fresh it is. */
.top { display: flex; align-items: center; gap: 0.5rem 1.5rem; flex-wrap: wrap;
  padding: 0 1.25rem; border-bottom: 1px solid var(--_line); }
.tabs { display: flex; gap: 1.5rem; }
.tabs button { min-height: 3rem; padding: 0; border: 0; border-radius: 0; background: none;
  color: var(--_quiet); box-shadow: inset 0 0 transparent; white-space: nowrap; }
.tabs button:hover { color: var(--_ink); }
.tabs [aria-current] { color: var(--_ink); box-shadow: inset 0 -2px var(--_accent); }
.fresh { margin-inline-start: auto; display: flex; align-items: center; gap: 0.25rem;
  color: var(--_quiet); font-size: 0.8125rem; }
.notice { padding: 0.6rem 1.25rem; background: var(--_chosen); }
.notice.bad { background: color-mix(in oklab, var(--_bad) 11%, var(--_page)); }
.empty { padding: 3rem 1.25rem; color: var(--_quiet); max-width: 34rem; }

/* The counts are the filter. */
.overview { display: flex; flex-wrap: wrap; align-items: end; justify-content: space-between;
  gap: 0.75rem 2rem; padding: 1.125rem 1.25rem 0.25rem; }
.counts { display: flex; gap: 0 1.75rem; }
.activity { margin: 0 0 0.5rem; flex: 0 1 17rem; min-width: 11rem; display: grid; gap: 0.375rem; }
.activity svg { width: 100%; height: 2.5rem; stroke: none; border-bottom: 1px solid var(--_line); }
.activity figcaption { display: flex; flex-wrap: wrap; gap: 0 0.75rem; font-size: 0.8125rem; color: var(--_quiet); }
.activity b { font-weight: 600; color: var(--_ink); }
.activity .bad b { color: var(--_bad); }
.activity .space { fill: transparent; }
.activity g:hover .space { fill: var(--_wash); }
.activity .good { fill: color-mix(in oklab, var(--_accent) 55%, var(--_page)); }
.activity rect.bad { fill: var(--_bad); }
.counts fieldset { display: flex; flex-wrap: wrap; gap: 0.25rem; min-width: 0; margin-inline-start: -0.625rem; }
.counts legend { padding: 0 0 0.125rem 0.625rem; font-size: 0.8125rem; color: var(--_quiet); }
.count { display: grid; align-content: start; text-align: start; min-width: 6.25rem;
  padding: 0.375rem 0.625rem 0.5rem; border: 1px solid transparent; font-weight: 400; }
.count .amount { white-space: nowrap; font-size: 1.5rem; line-height: 1.25; font-weight: 600; letter-spacing: -0.02em; }
.count.none .amount { color: var(--_edge); font-weight: 400; }
.count .name { display: flex; align-items: center; gap: 0.35rem; font-size: 0.8125rem; }
.count[aria-pressed="true"] { background: var(--_chosen); border-color: var(--_accent); }
.count.failed:not(.none) .amount { color: var(--_bad); }
.count.uncertain:not(.none) .amount { color: var(--_care); }

.filters { display: flex; flex-wrap: wrap; align-items: end; gap: 0.75rem; padding: 0.875rem 1.25rem 1rem; }
.show-filters { display: none; }
.filters label { flex: 1 1 7rem; max-width: 17rem; display: grid; gap: 0.2rem; }

/* Why jobs failed. */
.reasons { padding: 0 1.25rem 1rem; }
.reasons h2 { font-size: 0.8125rem; font-weight: 400; letter-spacing: 0; color: var(--_quiet); padding-bottom: 0.25rem; }
.reasons ul { list-style: none; margin: 0 0 0 -0.625rem; padding: 0; max-width: 38rem; }
.reasons button { display: grid; grid-template-columns: 3.5rem minmax(0, 1fr) auto; gap: 0.75rem; width: 100%;
  border-color: transparent; padding: 0.3rem 0.625rem; font-weight: 400; text-align: start; align-items: baseline; }
.reasons b { text-align: end; font-weight: 600; }
.reasons .of { display: flex; flex-wrap: wrap; gap: 0 0.75rem; }
.reasons .error { min-width: 0; overflow-wrap: anywhere; }
.reasons time { color: var(--_quiet); font-size: 0.8125rem; }

/* Tables. */
.list { position: relative; }
.list table { transition: opacity 0.15s 0.25s; }
.list[aria-busy="true"] table { opacity: 0.5; }
.is-choice { width: 1%; }
.is-choice + :is(th, td) { padding-inline-start: 0.25rem; }
:is(th, td).is-choice { padding-inline-end: 0; }
.choice { display: grid; place-items: center; width: 1.5rem; height: 1.5rem; margin: -0.125rem 0 -0.125rem -0.25rem; cursor: pointer; }
input[type="checkbox"] { width: 1rem; height: 1rem; min-height: 0; margin: 0; accent-color: var(--_accent); cursor: pointer; }
.chosen { position: sticky; bottom: 0; display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem 0.75rem;
  padding: 0.75rem 1.25rem; border-top: 1px solid var(--_edge); background: var(--_page); }
.chosen p:first-child { margin-inline-end: auto; font-weight: 550; }
.hint { color: var(--_quiet); }
table { width: 100%; border-collapse: collapse; }
th { padding: 0.5rem 0.75rem; text-align: start; font-size: 0.8125rem; font-weight: 500;
  color: var(--_quiet); border-block: 1px solid var(--_line); white-space: nowrap; }
td { padding: 0.55rem 0.75rem; vertical-align: top; border-bottom: 1px solid var(--_line); }
:is(th, td):first-child { padding-inline-start: 1.25rem; }
:is(th, td):last-child { padding-inline-end: 1.25rem; }
.end { text-align: end; }
td.end { white-space: nowrap; }
:is(.jobs, .schedules) tbody tr { cursor: pointer; }
:is(.jobs, .schedules) tbody tr:hover { background: var(--_wash); }
tr:has([aria-expanded="true"]) { background: var(--_chosen); }
.is-state { width: 8.5rem; white-space: nowrap; }
.is-job > :is(span, code), .is-job > div > :is(code, .error, span) { display: block; color: var(--_quiet); font-size: 0.8125rem; }
.jobs .is-job > div { display: flex; align-items: baseline; gap: 0.25rem 0.75rem; }
.jobs .is-job > div > .progress { flex-wrap: nowrap; align-self: center; }
.is-job > div > .error { flex: 1; -webkit-line-clamp: 1; }
.jobs .kind { flex: none; max-width: 60%; }
.is-when, .is-attempts { color: var(--_quiet); }
.actions:empty { display: none; }
.kind { display: inline; min-height: 0; padding: 0; border: 0; background: none !important;
  font-weight: 600; text-align: start; }
.error, .is-job > div > .error { color: var(--_bad); }
:is(.uncertain, .retrying) .is-job > div > .error, .error:is(.uncertain, .retrying) { color: var(--_care); }
.is-job > div > .error { display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical;
  overflow: hidden; }
.more { display: flex; justify-content: center; align-items: center; gap: 0.5rem; padding: 1rem 1.25rem 1.5rem;
  color: var(--_quiet); }
.more button:not(.quiet), .empty button { color: var(--_ink); }
.empty button { margin-inline-start: 0.5rem; }
.zone { color: var(--_quiet); font-size: 0.8125rem; }

.state { display: inline-flex; align-items: center; gap: 0.4rem; }
.sign { font-size: 1rem; flex: none; }
.failed .sign, .health.lost { color: var(--_bad); }
:is(.uncertain, .retrying) .sign, .health.stopping { color: var(--_care); }
:is(.running, .succeeded) .sign, .health.running { color: var(--_accent); }
.none .sign, :is(.waiting, .scheduled, .cancelled) .sign { color: var(--_quiet); }

progress { appearance: none; border: 0; height: 0.375rem; width: 8rem; max-width: 100%;
  border-radius: 1rem; overflow: hidden; background: var(--_line); }
progress::-webkit-progress-bar { background: var(--_line); }
progress::-webkit-progress-value { background: var(--_accent); border-radius: 1rem; transition: inline-size 0.4s; }
progress::-moz-progress-bar { background: var(--_accent); border-radius: 1rem; }
.is-job .progress, .big-progress .progress { display: flex; flex-wrap: wrap; align-items: center; gap: 0.1rem 0.6rem; }
.load { display: grid; gap: 0.3rem; }
.load span { font-size: 0.8125rem; color: var(--_quiet); }

/* One job beside the list. */
.split.opened { display: grid; grid-template-columns: minmax(0, 1fr) minmax(22rem, 34%); }
.detail { border-inline-start: 1px solid var(--_line); border-top: 1px solid var(--_line);
  padding: 1rem 1.25rem 2rem; display: grid; gap: 1rem; align-content: start;
  position: sticky; top: 0; max-height: 100vh; overflow: auto; }
.detail:focus { outline: none; }
.detail header { display: flex; justify-content: space-between; gap: 1rem; }
.detail .notice, dialog .notice { padding: 0.6rem 0.75rem; border-radius: var(--_radius); }
.facts-line { display: flex; flex-wrap: wrap; gap: 0.15rem 0.6rem; margin-top: 0.2rem; }
.facts-line time { color: var(--_quiet); }
.big-progress progress { width: 100%; height: 0.5rem; }
.copy { min-height: 0; padding: 0; border: 0; color: var(--_accent); font-size: 0.8125rem; }
.copy:hover { background: none; text-decoration: underline; }
.actions { display: flex; flex-wrap: wrap; gap: 0.5rem; }
dl { display: grid; gap: 0.35rem; }
dl div { display: grid; grid-template-columns: 6.5rem minmax(0, 1fr); gap: 0.75rem; }
dt { color: var(--_quiet); }
pre { padding: 0.75rem; border-radius: var(--_radius); background: var(--_wash); max-height: 18rem;
  overflow: auto; white-space: pre-wrap; }
.detail > .quiet { justify-self: start; margin-inline-start: -0.8rem; }
.timeline { list-style: none; }
.timeline li { padding: 0 0 1rem 1.125rem; border-inline-start: 1px solid var(--_line); position: relative;
  margin-inline-start: 0.25rem; }
.timeline li:last-child { border-color: transparent; padding-bottom: 0; }
.timeline li::before { content: ""; position: absolute; inset: 0.4rem auto auto -0.28rem; width: 0.5rem;
  height: 0.5rem; border-radius: 50%; background: var(--_edge); }
.timeline li:is(.failed, .lease_lost)::before { background: var(--_bad); }
.timeline li:is(.retrying, .uncertain)::before { background: var(--_care); }
.timeline li.succeeded::before { background: var(--_accent); }
.timeline p:first-child { display: flex; justify-content: space-between; gap: 0.75rem; }
.timeline strong { font-weight: 550; }
.timeline :is(time, .by) { color: var(--_quiet); font-size: 0.8125rem; }

/* Questions. */
dialog { width: min(30rem, calc(100vw - 2rem)); padding: 0; border: 1px solid var(--_line);
  border-radius: calc(var(--_radius) * 2); background: var(--_page); color: inherit;
  box-shadow: 0 1rem 3rem rgb(0 0 0 / 28%); }
dialog::backdrop { background: rgb(5 12 9 / 45%); }
dialog form { padding: 1.25rem; display: grid; gap: 0.9rem; }
dialog footer { display: flex; justify-content: end; gap: 0.5rem; margin-top: 0.25rem; }
.wide { display: grid; gap: 0.25rem; }
.choices { display: grid; gap: 0.6rem; }
.choices label { display: flex; gap: 0.6rem; }
.choices strong { display: block; color: var(--_ink); font-size: 0.875rem; }
dialog progress { width: 100%; height: 0.5rem; }
.refused { margin: 0; padding: 0; list-style: none; display: grid; gap: 0.35rem; max-height: 14rem; overflow: auto; }
.keys { gap: 0.5rem; }
kbd { font: 600 0.8125rem var(--_mono); }
.periods { display: grid; grid-template-columns: 1fr 1fr; gap: 0.75rem; }

@container fairlane (max-width: 62rem) {
  .counts { flex-wrap: wrap; gap: 0.75rem 1rem; }
  .count { min-width: 5rem; padding-inline: 0.5rem; }
  .activity { flex: 1 1 100%; grid-template-columns: auto 1fr; align-items: end; gap: 1rem; }
  .activity svg { height: 1.75rem; }
  .split.opened { display: block; }
  .split.opened .list, :is(.overview, .filters, .reasons):has(~ .opened) { display: none; }
  .detail { border: 0; border-top: 1px solid var(--_line); max-height: none; position: static; }
}
@container fairlane (max-width: 42rem) {
  .top, .filters, .overview, .reasons { padding-inline: 1rem; }
  .activity { grid-template-columns: 1fr; gap: 0.375rem; }
  .fresh .keys-help { display: none; }
  .top { gap: 0.5rem; flex-wrap: nowrap; }
  .tabs { gap: 1rem; }
  .age, .is-tenant:has(i), .is-owner:has(i) { display: none !important; }
  .fresh button { white-space: nowrap; }
  .counts { display: grid; grid-template-columns: 1fr 1fr; gap: 0.5rem; }
  .counts fieldset { display: grid; grid-template-columns: 1fr 1fr; margin-inline-start: -0.5rem; }
  .counts fieldset:first-child { grid-column: 1 / -1; grid-template-columns: repeat(4, 1fr); }
  .counts legend { padding-inline-start: 0.5rem; }
  .count { min-width: 0; padding-inline: 0.5rem; }
  .count .amount { font-size: 1.125rem; }
  .count .name .sign { display: none; }
  .show-filters { display: block; }
  .filters:not(.open) label:not(.used) { display: none; }
  .filters label { flex-basis: 40%; max-width: none; }
  thead { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
  tr { display: flex; flex-wrap: wrap; gap: 0.1rem 0.75rem; padding: 0.7rem 1rem;
    border-bottom: 1px solid var(--_line); }
  td, :is(th, td):first-child, :is(th, td):last-child { display: block; padding: 0; border: 0; text-align: start; }
  .jobs .is-job { order: -1; flex: 1 1 calc(100% - 3rem); }
  .jobs .is-choice { order: -2; }
  .jobs:has(.is-choice) .is-state { padding-inline-start: 2rem; }
  td.is-choice, td.is-choice + td { width: auto; }
  .is-job { flex: 1 1 100%; }
  .jobs .is-job > div { flex-wrap: wrap; }
  .is-job > div > .error { flex: 1 1 100%; -webkit-line-clamp: 2; }
  .is-state { width: auto; }
  .is-when { margin-inline-start: auto; }
  .jobs .is-attempts { display: none; }
  .is-tenant, .is-owner { color: var(--_quiet); }
  .workers tr { display: grid; grid-template-columns: 1fr 1fr; gap: 0.5rem 1rem; }
  .workers td:last-child { grid-area: 1 / 2; }
  .workers td.end { text-align: end; }
  .workers td:nth-child(3)::after { content: " running"; }
  .workers progress { width: 100%; }
}
@media (pointer: coarse) {
  button, input { min-height: 2.75rem; }
  .kind { min-height: 0; }
}
@media (prefers-reduced-motion: reduce) {
  progress::-webkit-progress-value { transition: none; }
}
`;
