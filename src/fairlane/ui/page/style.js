/** The look. An app changes it with the custom properties at the top. */

const STYLE = `
:host {
  --_font: var(--fairlane-font, system-ui, sans-serif);
  --_mono: var(--fairlane-mono, ui-monospace, "SF Mono", Menlo, Consolas, monospace);
  --_page: var(--fairlane-background, light-dark(#f6f8f7, #0c1311));
  --_ink: var(--fairlane-text, light-dark(#14201b, #e7eeea));
  --_accent: var(--fairlane-accent, light-dark(#0a6848, #6ad3a7));
  --_on-accent: var(--fairlane-on-accent, light-dark(#ffffff, #07130e));
  --_radius: var(--fairlane-radius, 6px);

  --_panel: light-dark(color-mix(in oklab, var(--_page), white 80%), color-mix(in oklab, var(--_page), var(--_ink) 4%));
  --_quiet: color-mix(in oklab, var(--_ink) 64%, var(--_page));
  --_line: color-mix(in oklab, var(--_ink) 11%, var(--_page));
  --_edge: color-mix(in oklab, var(--_ink) 24%, var(--_page));
  --_wash: color-mix(in oklab, var(--_ink) 5%, transparent);
  --_chosen: color-mix(in oklab, var(--_accent) 10%, var(--_panel));
  --_good: light-dark(#0b7a53, #55c795);
  --_run: light-dark(#1c5fc4, #86b6ff);
  --_care: light-dark(#8a5300, #efb95c);
  --_bad: light-dark(#b8261d, #ff9386);
  /* The bars and their keys: told apart by people who do not see red or green. */
  --_bar-good: light-dark(#1f9a6e, #37a07f);
  --_bar-bad: light-dark(#b8261d, #e0584a);
  --_lift: 0 1px 2px light-dark(rgb(16 40 30 / 7%), rgb(0 0 0 / 30%));
  --_float: 0 0 0 1px var(--_line), 0 12px 32px -8px light-dark(rgb(16 40 30 / 28%), rgb(0 0 0 / 70%));

  display: block;
  container: fairlane / inline-size;
  background: var(--_page);
  color: var(--_ink);
  font: 400 0.8125rem/1.45 var(--_font);
  font-variant-numeric: tabular-nums;
  overflow-wrap: anywhere;
  -webkit-font-smoothing: antialiased;
  /* The page is written in English, whatever the app around it sets for its own text. */
  direction: ltr;
  text-align: start;
  text-indent: 0;
  text-transform: none;
  letter-spacing: normal;
  white-space: normal;
}
:host([theme="light"]) { color-scheme: light; }
:host([theme="dark"]) { color-scheme: dark; }
:host([hidden]) { display: none; }

*, ::before, ::after { box-sizing: border-box; }
h2, h3, p, ol, ul, dl, dd, pre, fieldset, figure { margin: 0; padding: 0; border: 0; }
ol, ul { list-style: none; }
h2 { font-size: 1rem; line-height: 1.35; font-weight: 600; letter-spacing: -0.01em; }
h3 { font-size: 0.8125rem; font-weight: 600; }
b, strong { font-weight: 600; }
i { color: color-mix(in oklab, var(--_quiet) 96%, var(--_page)); font-style: normal; }
code, pre { font-family: var(--_mono); font-size: 0.75rem; }
svg:not([height]) { width: 1rem; height: 1rem; }
svg { fill: none; stroke: currentColor; stroke-width: 1.5;
  stroke-linecap: round; stroke-linejoin: round; }
:focus-visible { outline: 2px solid var(--_accent); outline-offset: 2px; }

/* Controls. */
button, input { font: inherit; color: inherit; }
button { min-height: 2rem; padding: 0 0.75rem; border: 1px solid var(--_edge); border-radius: var(--_radius);
  background: var(--_panel); box-shadow: var(--_lift); font-weight: 500; cursor: pointer;
  transition: background 0.12s, border-color 0.12s; }
button:hover { background: color-mix(in oklab, var(--_ink) 5%, var(--_panel)); }
button:disabled { opacity: 0.45; cursor: default; }
button.primary { border-color: transparent; background: var(--_accent); color: var(--_on-accent); }
button.primary:hover { background: color-mix(in oklab, var(--_accent), var(--_ink) 14%); }
button.danger { border-color: transparent; background: var(--_bad); color: var(--_panel); }
button.danger:hover { background: color-mix(in oklab, var(--_bad), var(--_ink) 14%); }
:is(button.quiet, button.icon) { border-color: transparent; background: none; box-shadow: none; }
:is(button.quiet, button.icon):hover { background: var(--_wash); }
button.quiet { color: var(--_quiet); }
button.quiet:hover { color: var(--_ink); }
button.icon { padding: 0; width: 2rem; display: inline-grid; place-items: center; flex: none; color: var(--_quiet); }
button.icon:hover { color: var(--_ink); }
select, input:not([type="checkbox"], [type="radio"]) { min-height: 2.125rem; padding: 0 0.625rem; color: inherit; font: inherit;
  border: 1px solid var(--_edge); border-radius: var(--_radius); background: var(--_panel); }
input:not([type="checkbox"], [type="radio"]) { width: 100%; }
select { appearance: none; padding-inline-end: 1.75rem; background-repeat: no-repeat; background-size: 0.3125rem 0.3125rem;
  background-image: linear-gradient(45deg, transparent 50%, var(--_quiet) 50%), linear-gradient(-45deg, transparent 50%, var(--_quiet) 50%);
  background-position: calc(100% - 1rem) 55%, calc(100% - 0.6875rem) 55%; }
:is(select, input:not([type="checkbox"], [type="radio"])):focus { outline: 0; border-color: var(--_accent);
  box-shadow: 0 0 0 3px color-mix(in oklab, var(--_accent) 22%, transparent); }
:is([type="checkbox"], [type="radio"]) { appearance: none; flex: none; width: 1rem; height: 1rem; margin: 0;
  border: 1px solid var(--_edge); background: var(--_panel) center / 100% no-repeat; cursor: pointer; }
[type="checkbox"] { border-radius: 4px; }
[type="radio"] { border-radius: 50%; margin-top: 0.125rem; }
:is([type="checkbox"], [type="radio"]):hover { border-color: var(--_accent); }
[type="checkbox"]:checked { border-color: var(--_accent); background-color: var(--_accent); }
[type="checkbox"]:checked::before { content: ""; display: block; width: 0.3rem; height: 0.55rem;
  margin: 0.05rem auto 0; border: solid var(--_on-accent); border-width: 0 2px 2px 0; transform: rotate(45deg); }
[type="radio"]:checked { border: 5px solid var(--_accent); }

/* Head: where you are, and how fresh it is. */
.top { display: flex; align-items: center; gap: 1.5rem; min-height: 3.25rem;
  padding: 0 1.25rem;
  background: var(--_panel); border-bottom: 1px solid var(--_line); }
.tabs { display: flex; align-self: stretch; gap: 0.25rem; margin-inline-start: -0.75rem; }
slot[name="brand"]::slotted(*) { flex: none; }
.tabs button { position: relative; height: auto; border: 0; border-radius: 0; background: none; box-shadow: none;
  color: var(--_quiet); font-size: 0.875rem; white-space: nowrap; }
.tabs button:hover { color: var(--_ink); }
.tabs [aria-current] { color: var(--_ink); font-weight: 600; }
.tabs [aria-current]::after { content: ""; position: absolute; inset: auto 0.75rem -1px; height: 2px;
  border-radius: 2px 2px 0 0; background: var(--_accent); }
.tool svg { display: none; }
.fresh { margin-inline-start: auto; display: flex; align-items: center; gap: 0.125rem; color: var(--_quiet); }
.age { display: inline-flex; align-items: center; gap: 0.5rem; margin-inline-end: 0.5rem; font-size: 0.75rem; }
.age::before { content: ""; width: 0.4375rem; height: 0.4375rem; border-radius: 50%; background: var(--_edge); }
.age.live::before { background: var(--_good); box-shadow: 0 0 0 3px color-mix(in oklab, var(--_good) 20%, transparent); }
main { display: flex; flex-direction: column; min-height: inherit; }
.content { flex: 1; display: flex; flex-direction: column; box-sizing: border-box; width: 100%; padding: 1.25rem; }

.notice { padding: 0.625rem 0.875rem; border-radius: var(--_radius); background: var(--_chosen);
  box-shadow: inset 3px 0 var(--_accent); }
.notice.bad { background: color-mix(in oklab, var(--_bad) 9%, var(--_panel)); box-shadow: inset 3px 0 var(--_bad); }
main > .notice { margin: 1rem 1.25rem 0; }
.empty { padding: 4.5rem 1.25rem; color: var(--_quiet); text-align: center; text-wrap: balance; }
.empty button { display: block; margin: 0.875rem auto 0; color: var(--_ink); }
.empty button.quiet { color: var(--_quiet); }

/* The last hour. */
.activity { display: grid; grid-template-columns: 11rem minmax(0, 1fr); gap: 0.25rem 1.5rem; min-height: 5.5rem;
  padding-bottom: 1.25rem; }
.activity figcaption { grid-row: span 2; display: grid; align-content: start; gap: 0.125rem; }
.activity h2 { font-size: 0.8125rem; padding-bottom: 0.125rem; }
.activity figcaption p { color: var(--_quiet); }
.activity b { color: var(--_ink); }
.key { white-space: nowrap; }
.key::before { content: ""; display: inline-block; width: 0.5rem; height: 0.5rem; margin-inline: 0.125rem 0.375rem;
  border-radius: 2px; background: var(--_bar-good); }
.key.failed::before { background: var(--_bar-bad); }
.activity figcaption .key::before { margin-inline: 0.25rem; }
.bars { display: flex; align-items: end; height: 3.25rem; border-bottom: 1px solid var(--_edge); }
.bars > div { position: relative; flex: 1; height: 100%; padding: 0 1px; display: flex; flex-direction: column;
  justify-content: end; gap: 1px; border-radius: 3px 3px 0 0; }
.bars > div:hover { background: var(--_wash); }
.bars svg { width: 100%; max-width: 2rem; margin-inline: auto; background: var(--_bar-good); }
.bars svg:first-child { border-radius: 2px 2px 0 0; }
.bars svg.failed { background: var(--_bar-bad); }
.tip { display: none; position: absolute; z-index: 5; inset: calc(100% + 0.25rem) auto auto 50%; translate: -50%;
  padding: 0.5rem 0.75rem; border-radius: var(--_radius); background: var(--_panel); box-shadow: var(--_float);
  white-space: nowrap; pointer-events: none; }
.bars > div:hover .tip { display: grid; gap: 0.125rem; }
.bars > div:nth-child(-n + 3) .tip { left: 0; translate: 0; }
.bars > div:nth-last-child(-n + 3) .tip { inset-inline: auto 0; translate: 0; }
.axis { display: flex; justify-content: space-between; color: var(--_quiet); font-size: 0.75rem; }

/* The states and the filters stand on top of the list they are about. */
.finder { border: 1px solid var(--_line); border-bottom: 0; border-radius: calc(var(--_radius) + 4px) calc(var(--_radius) + 4px) 0 0;
  background: var(--_panel); }
.counts { display: flex; align-items: center; padding: 0.5rem; gap: 0.125rem; overflow-x: auto; scrollbar-width: none; }
.counts fieldset { display: contents; }
.counts fieldset::before { content: ""; flex: none; align-self: stretch; width: 1px; margin: 0.375rem 0.375rem; background: var(--_line); }
.count { flex: none; display: flex; align-items: center; gap: 0.5rem; padding: 0 0.625rem; border-color: transparent;
  background: none; box-shadow: none; white-space: nowrap; }
.count .name { display: flex; align-items: center; gap: 0.375rem; }
.count .amount { color: var(--_quiet); font-size: 0.75rem; }
.count.none { color: var(--_quiet); font-weight: 400; }
.count[aria-pressed="true"] { background: var(--_chosen); border-color: color-mix(in oklab, var(--_accent) 40%, var(--_panel));
  color: var(--_ink); }
.count:is(.failed, .uncertain):not(.none) .amount { padding: 0 0.375rem; border-radius: 1rem; font-weight: 600; }
.count.failed:not(.none) .amount { color: var(--_bad); background: color-mix(in oklab, var(--_bad) 9%, transparent); }
.count.uncertain:not(.none) .amount { color: var(--_care); background: color-mix(in oklab, var(--_care) 15%, transparent); }

.filters { display: flex; align-items: center; gap: 0.5rem; padding: 0 0.75rem 0.75rem; }
.fields { flex: 1; display: flex; align-items: stretch; min-width: 0; border: 1px solid var(--_edge);
  border-radius: var(--_radius); background: var(--_page); }
.fields:focus-within { border-color: var(--_accent); box-shadow: 0 0 0 3px color-mix(in oklab, var(--_accent) 18%, transparent); }
.magnifier { flex: none; align-self: center; margin-inline: 0.75rem 0.125rem; color: var(--_quiet); }
.fields label { flex: 1 1 8rem; min-width: 0; display: flex; align-items: center; gap: 0.5rem; padding-inline-start: 0.625rem;
  cursor: text; }
.fields label + label { border-inline-start: 1px solid var(--_line); }
.fields label:nth-of-type(2) { flex-grow: 1.4; }
.fields label > span { flex: none; color: var(--_quiet); font-size: 0.75rem; }
.fields label.used > span { color: var(--_accent); font-weight: 600; }
.fields input:not([type="checkbox"], [type="radio"]) { padding: 0; min-height: 2.125rem; border: 0; background: none;
  box-shadow: none; text-overflow: ellipsis; }
.fields input::placeholder { color: color-mix(in oklab, var(--_quiet) 85%, var(--_page)); }
.show-filters, .order { display: none; }

/* When the jobs were submitted. */
.time { position: relative; flex: none; }
.time summary { display: flex; align-items: center; gap: 0.5rem; min-height: 2.25rem; padding: 0 0.75rem; list-style: none;
  border: 1px solid var(--_edge); border-radius: var(--_radius); background: var(--_page); cursor: pointer; white-space: nowrap; }
.time summary::-webkit-details-marker { display: none; }
.time summary > :is(svg, span) { color: var(--_quiet); }
.time summary > span { font-size: 0.75rem; }
.time summary > b { font-weight: 400; }
.time.used summary > :is(svg, span) { color: var(--_accent); font-weight: 600; }
.time:is([open], .used) summary { border-color: color-mix(in oklab, var(--_accent) 55%, var(--_edge)); }
.times { position: absolute; z-index: 4; inset: calc(100% + 0.375rem) 0 auto auto; display: grid; overflow: hidden;
  grid-template-columns: 10rem 15rem; border-radius: calc(var(--_radius) + 4px); background: var(--_panel); box-shadow: var(--_float); }
.ready { display: grid; align-content: start; padding: 0.5rem; }
.ready button { justify-content: start; text-align: start; font-weight: 400; color: var(--_ink); }
.ready [aria-pressed="true"] { background: var(--_chosen); font-weight: 550; }
.dates { display: grid; align-content: start; gap: 0.875rem; padding: 0.875rem; border-inline-start: 1px solid var(--_line); }
.wrong { color: var(--_bad); }

/* Why jobs failed. */
.reasons { padding: 0.75rem 0.75rem 0.625rem; border: solid var(--_line); border-width: 1px 1px 0; background: var(--_panel); }
.reasons h2 { padding: 0 0.625rem 0.25rem; font-size: 0.75rem; font-weight: 500; letter-spacing: 0; color: var(--_quiet); }
.reasons button { display: grid; grid-template-columns: 2.5rem minmax(0, 1fr) auto; gap: 0.75rem; align-items: baseline;
  width: 100%; padding: 0.3125rem 0.625rem; border-color: transparent; background: none; box-shadow: none; font-weight: 400;
  text-align: start; }
.reasons button:hover { background: var(--_wash); }
.reasons b { justify-self: end; color: var(--_bad); }
.reasons .of { display: flex; flex-wrap: wrap; gap: 0 0.75rem; font-weight: 500; }
.reasons .error { min-width: 0; font-weight: 400; }
.reasons time { color: var(--_quiet); font-size: 0.75rem; }

/* Tables. */
.split { flex: 1; display: grid; border: 1px solid var(--_line); border-radius: calc(var(--_radius) + 4px); background: var(--_panel); }
:is(.finder, .reasons) ~ .split { border-start-start-radius: 0; border-start-end-radius: 0; }
.list { container: list / inline-size; position: relative; min-width: 0; display: flex; flex-direction: column; }
.list table { transition: opacity 0.15s 0.25s; }
.list[aria-busy="true"] table { opacity: 0.5; }
table { width: 100%; border-collapse: separate; border-spacing: 0; }
thead th { position: sticky; top: 0; z-index: 2; height: 2.125rem; padding: 0 0.75rem; text-align: start; white-space: nowrap;
  font-size: 0.75rem; font-weight: 500; color: var(--_quiet); border-bottom: 1px solid var(--_line);
  background: color-mix(in oklab, var(--_page) 55%, var(--_panel)); }
:is(.finder, .reasons) ~ .split thead th { border-top: 1px solid var(--_line); }
.finder ~ .split { border-top: 0; }
:is(.schedules, .workers) thead th:first-child { border-start-start-radius: calc(var(--_radius) + 3px); }
:is(.schedules, .workers) thead th:last-child { border-start-end-radius: calc(var(--_radius) + 3px); }
td { height: 2.75rem; padding: 0.375rem 0.75rem; vertical-align: middle; border-bottom: 1px solid var(--_line); }
tbody tr:last-child td { border-bottom: 0; }
:is(th, td):first-child { padding-inline-start: 1.125rem; }
:is(th, td):last-child { padding-inline-end: 1.125rem; }
thead th.end, .end { text-align: end; }
th button { min-height: 0; height: 100%; padding: 0; gap: 0.25rem; border: 0; background: none !important; box-shadow: none;
  color: inherit; font-size: inherit; font-weight: inherit; }
th button:hover, th:not([aria-sort="none"]) button { color: var(--_ink); }
th button svg { width: 0.75rem; height: 0.75rem; opacity: 0; transition: rotate 0.15s; vertical-align: -0.125rem; margin-inline-start: 0.25rem; }
th button:is(:hover, :focus-visible) svg { opacity: 0.5; }
th:not([aria-sort="none"]) svg { opacity: 1; }
th[aria-sort="ascending"] svg { rotate: 180deg; }
/* The arrow of a column that ends on the right stands before its name. */
th.end button { display: inline-flex; flex-direction: row-reverse; align-items: center; }
th.end svg { margin-inline: 0; }
td.end { white-space: nowrap; }
:is(.jobs, .schedules) tbody tr { cursor: pointer; }
:is(.jobs, .schedules) tbody tr:hover { background: var(--_wash); }
tr:has(:is([aria-expanded="true"], [data-choose]:checked)) { background: var(--_chosen); }
tr:has([aria-expanded="true"]) td:first-child { box-shadow: inset 2px 0 var(--_accent); }
:is(th, td).is-choice { width: 2.5rem; padding-inline-end: 0; }
.choice { display: grid; place-items: center; width: 1.75rem; height: 1.75rem; margin-inline-start: -0.375rem; cursor: pointer; }
.is-state { width: 8rem; white-space: nowrap; }
.is-tenant, .is-owner { width: 13%; }
.is-attempts { width: 5.5rem; }
.is-submitted { width: 8.5rem; }
.is-when { width: 8.5rem; }
.jobs { table-layout: fixed; }
td:is(.is-tenant, .is-owner, .is-when, .is-attempts, .is-submitted) { color: var(--_quiet); }
.is-job > :is(span, code) { display: block; color: var(--_quiet); font-size: 0.75rem; }
.jobs .is-job > div { display: flex; align-items: center; gap: 0.75rem; }
.is-job > div > .progress { flex: 1; }
.is-job > div > :is(code, span) { color: var(--_quiet); font-size: 0.75rem; }
.is-job > div > .error { flex: 1; display: -webkit-box; -webkit-line-clamp: 1; -webkit-box-orient: vertical; overflow: hidden;
  font-size: 0.8125rem; }
.kind { flex: none; max-width: 60%; min-height: 0; padding: 0; border: 0; background: none !important; box-shadow: none;
  font-weight: 550; font-size: 0.8125rem; text-align: start; }
.is-job strong { font-weight: 550; }
.error, .is-job > div > .error { color: var(--_bad); }
:is(.uncertain, .retrying) .is-job > div > .error, .error:is(.uncertain, .retrying) { color: var(--_care); }
.schedules td > code { padding: 0.125rem 0.375rem; border-radius: 4px; background: var(--_wash); }
.zone { margin-inline-start: 0.25rem; color: var(--_quiet); font-size: 0.75rem; }

/* The bar with the pages stays at the bottom of the window. */
.pager { position: sticky; bottom: 0; z-index: 2; display: flex; flex-wrap: wrap; align-items: center; gap: 0.375rem 1rem;
  margin-top: auto; padding: 0.5rem 0.75rem 0.5rem 1.125rem; border-top: 1px solid var(--_line);
  border-radius: 0 0 calc(var(--_radius) + 3px) calc(var(--_radius) + 3px);
  background: var(--_panel); color: var(--_quiet); font-variant-numeric: tabular-nums; }
.pager b { color: var(--_ink); font-weight: 600; }
.pager .rows { display: flex; align-items: center; gap: 0.5rem; margin-inline-start: auto; }
.pager nav { display: flex; align-items: center; gap: 0.125rem; }
.pager nav button { transition: none; min-width: 2rem; padding: 0 0.375rem; border-color: transparent; background: none; box-shadow: none; }
.pager nav button:hover:not(:disabled) { background: var(--_wash); }
.pager [aria-current] { background: var(--_chosen) !important; border-color: color-mix(in oklab, var(--_accent) 40%, var(--_panel)); }
.pager .gap { min-width: 1.5rem; text-align: center; }
.pager .place { display: none; }
.link { min-height: 0; padding: 0; border: 0; background: none !important; box-shadow: none; color: var(--_accent);
  text-decoration: underline; text-underline-offset: 0.2em; }

/* What can be done with the chosen jobs. */
.chosen { position: sticky; bottom: 4rem; z-index: 3; display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem;
  width: fit-content; max-width: calc(100% - 2rem); margin: 0.75rem auto 1rem; padding: 0.5rem 0.5rem 0.5rem 1rem;
  border-radius: calc(var(--_radius) + 4px); background: var(--_panel); box-shadow: var(--_float); }
.chosen p:first-child { margin-inline-end: 1rem; font-weight: 550; }
.hint { color: var(--_quiet); }

/* States. */
.state { vertical-align: middle; display: inline-flex; align-items: center; gap: 0.375rem; }
.sign { flex: none; }
:is(.failed .sign, .lost .sign, .health.lost) { color: var(--_bad); }
:is(.uncertain .sign, .retrying .sign, .health.stopping) { color: var(--_care); }
.running .sign { color: var(--_run); }
:is(.succeeded .sign, .health.running) { color: var(--_good); }
:is(.none, .waiting, .scheduled, .cancelled) .sign { color: var(--_quiet); }
.health { display: flex !important; align-items: center; gap: 0.375rem; }
.health::before { content: ""; width: 0.375rem; height: 0.375rem; border-radius: 50%; background: currentColor; }

progress { appearance: none; border: 0; height: 0.3125rem; width: 7rem; max-width: 100%; border-radius: 1rem; overflow: hidden;
  background: color-mix(in oklab, var(--_ink) 12%, var(--_panel)); }
progress::-webkit-progress-bar { background: none; }
progress::-webkit-progress-value { background: var(--_run); border-radius: 1rem; transition: inline-size 0.4s; }
progress::-moz-progress-bar { background: var(--_run); border-radius: 1rem; }
.lost progress::-webkit-progress-value { background: var(--_quiet); }
.lost progress::-moz-progress-bar { background: var(--_quiet); }
.progress { display: flex; align-items: center; gap: 0.625rem; min-width: 0; }
.progress progress { flex: 0 1 7rem; min-width: 3rem; }
.percent { flex: none; font-weight: 550; color: var(--_ink); }
.step { min-width: 0; }
tr .step { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.load { display: grid; gap: 0.375rem; max-width: 10rem; }
.load progress { width: 100%; }
.load span, .aside { font-size: 0.75rem; color: var(--_quiet); }
.workers td { padding-block: 0.625rem; vertical-align: top; }
.workers .is-job { min-width: 12rem; }
.workers .aside { display: block; margin-block-start: 0.25rem; }
.loads { display: grid; grid-template-columns: repeat(2, minmax(6rem, 10rem)); gap: 1rem; }
.lanes { display: flex; flex-wrap: wrap; gap: 0.375rem 1.25rem; margin: 0; padding: 0; list-style: none; }
.lanes li { min-width: 0; overflow-wrap: anywhere; }
.lanes .aside { margin: 0; }
:is(.lanes, .workers) .full { color: var(--_care); font-weight: 550; }

/* One job beside the list. */
.split.opened { display: grid; grid-template-columns: minmax(0, 1fr) minmax(22rem, 34%); }
.detail { display: grid; gap: 1.125rem; align-content: start; padding: 1.125rem 1.25rem 1.75rem; position: sticky; top: 0;
  max-height: 100vh; overflow: auto; border: solid var(--_line); border-width: 1px 0 0 1px; }
.detail:focus { outline: none; }
dd:has(.copy) { display: flex; flex-wrap: wrap; gap: 0 0.75rem; }
.detail header { display: flex; align-items: start; justify-content: space-between; gap: 1rem; }
.detail header .icon { margin: -0.25rem -0.5rem 0 0; }
.facts-line { display: flex; flex-wrap: wrap; align-items: center; gap: 0.125rem 0.75rem; margin-top: 0.25rem; }
.facts-line time { color: var(--_quiet); }
.detail > .error { padding: 0.625rem 0.75rem; border-radius: var(--_radius); color: var(--_ink);
  background: color-mix(in oklab, var(--_bad) 8%, var(--_panel)); box-shadow: inset 3px 0 var(--_bad); }
.detail > .error:is(.uncertain, .retrying) { background: color-mix(in oklab, var(--_care) 9%, var(--_panel));
  box-shadow: inset 3px 0 var(--_care); }
.explains { color: var(--_quiet); }
.big-progress .progress { flex-wrap: wrap; }
.big-progress progress { flex: 1 0 60%; height: 0.4375rem; }
.big-progress .step { flex-basis: 100%; color: var(--_quiet); }
.copy { min-height: 0; padding: 0; border: 0; background: none !important; box-shadow: none; color: var(--_accent); font-size: 0.75rem; }
.copy:hover { text-decoration: underline; }
.actions { display: flex; flex-wrap: wrap; gap: 0.5rem; }
.actions:empty { display: none; }
.course { display: grid; gap: 0.375rem; }
.course svg:not([height]) { width: 100%; height: 0.5rem; border-radius: 1rem; stroke: none; }
.course .waited { fill: color-mix(in oklab, var(--_ink) 20%, var(--_panel)); }
.course .ran { fill: var(--_good); }
.course .ran.failed { fill: var(--_bad); }
.course .ran:is(.uncertain, .retrying) { fill: var(--_care); }
.course .ran.cancelled { fill: var(--_quiet); }
.course figcaption { display: flex; justify-content: space-between; gap: 1rem; color: var(--_quiet); }
.course b { color: var(--_ink); }
dl { display: grid; }
dl div { display: grid; grid-template-columns: 6.5rem minmax(0, 1fr); gap: 0.75rem; padding: 0.4375rem 0;
  border-bottom: 1px solid var(--_line); }
.detail dl div:first-child { border-top: 1px solid var(--_line); }
dt { color: var(--_quiet); }
pre { padding: 0.75rem; border: 1px solid var(--_line); border-radius: var(--_radius); background: var(--_page); max-height: 18rem;
  overflow: auto; white-space: pre-wrap; line-height: 1.55; }
.detail h3 { margin-bottom: -0.5rem; }
.detail > button { justify-self: start; }
.timeline li { padding: 0 0 1.125rem 1.25rem; border-inline-start: 1px solid var(--_line); position: relative;
  margin-inline-start: 0.25rem; }
.timeline li:last-child { border-color: transparent; padding-bottom: 0; }
.timeline li::before { content: ""; position: absolute; inset: 0.3125rem auto auto -0.3125rem; width: 0.5625rem; height: 0.5625rem;
  border-radius: 50%; border: 2px solid var(--_panel); background: var(--_edge); }
.timeline li:is(.failed, .lease_lost)::before { background: var(--_bad); }
.timeline li:is(.retrying, .uncertain)::before { background: var(--_care); }
.timeline li.succeeded::before { background: var(--_good); }
.timeline p:first-child { display: flex; justify-content: space-between; gap: 0.75rem; }
.timeline strong { font-weight: 550; }
.timeline :is(time, .by) { color: var(--_quiet); font-size: 0.75rem; }
.detail > .empty { padding: 0; text-align: start; }

/* Questions. */
dialog { width: min(28rem, calc(100vw - 2rem)); padding: 0; border: 0; border-radius: calc(var(--_radius) + 6px);
  background: var(--_panel); color: inherit; box-shadow: var(--_float); overflow: hidden auto; }
dialog::backdrop { background: rgb(8 18 14 / 48%); backdrop-filter: blur(2px); }
dialog form { display: grid; gap: 0.875rem; }
dialog form > * { margin-inline: 1.25rem; }
dialog form > h2 { margin-top: 1.25rem; margin-bottom: -0.375rem; }
dialog form > p:not(.notice) { color: var(--_quiet); text-wrap: pretty; }
dialog footer { display: flex; justify-content: end; gap: 0.5rem; margin: 0.375rem 0 0; padding: 0.75rem 1.25rem;
  border-top: 1px solid var(--_line); background: color-mix(in oklab, var(--_page) 55%, var(--_panel)); }
.wide, .periods label { display: grid; grid-template-columns: minmax(0, 1fr); gap: 0.3125rem; }
:is(.wide, .periods) span { font-weight: 500; }
.choices { display: grid; border: 1px solid var(--_line); border-radius: var(--_radius); overflow: hidden; }
.choices label { display: flex; gap: 0.75rem; padding: 0.625rem 0.75rem; cursor: pointer; }
.choices label + label { border-top: 1px solid var(--_line); }
.choices label:hover { background: var(--_wash); }
.choices label:has(:checked) { background: var(--_chosen); }
.choices span { color: var(--_quiet); }
.choices strong { display: block; color: var(--_ink); }
dialog progress { width: auto; height: 0.4375rem; }
.refused { display: grid; gap: 0.35rem; max-height: 14rem; overflow: auto; }
.keys div { grid-template-columns: minmax(0, 1fr) auto; align-items: center; }
.keys div:last-child { border-bottom: 0; }
.keys dd { order: -1; }
kbd { display: inline-block; min-width: 1.625rem; padding: 0.0625rem 0.4375rem; border: 1px solid var(--_edge); border-bottom-width: 2px;
  border-radius: 5px; background: var(--_page); font: 500 0.75rem/1.4 var(--_font); color: var(--_ink); text-align: center; }
.recurrence { display: grid; grid-template-columns: minmax(0, 3fr) minmax(0, 2fr); gap: 0.75rem; align-items: end; }
.recurrence > :is(.whole, .days) { grid-column: 1 / -1; }
.recurrence:is([data-key="hours"], [data-key="week"], [data-key="month"]) > .wide:first-child { grid-column: 1 / -1; }
.code { font-family: ui-monospace, monospace; }
.days { display: flex; gap: 0.25rem; margin: 0; padding: 0; border: 0; }
.days legend { padding: 0 0 0.3125rem; font-weight: 500; }
.days label { position: relative; flex: 1; }
.days input { position: absolute; inset: 0; width: 100%; height: 100%; margin: 0; opacity: 0; }
.days span { display: grid; place-items: center; min-height: 2.125rem; border: 1px solid var(--_edge); border-radius: var(--_radius); }
.days :checked + span { border-color: var(--_accent); background: var(--_chosen); font-weight: 600; }
.days :focus-visible + span { outline: 2px solid var(--_accent); outline-offset: 1px; }
.coming:not(.wrong) { display: grid; grid-template-columns: repeat(3, auto); justify-content: space-between; gap: 0.125rem 0.5rem; min-height: 2.5rem; }
.coming span { grid-column: 1 / -1; }
.coming b { color: var(--_ink); font-size: 0.75rem; font-weight: 550; }
dialog .coming.wrong { color: var(--_bad); }
.tag { margin-inline-start: 0.375rem; padding: 0.0625rem 0.4375rem; border-radius: 1rem; background: var(--_wash); color: var(--_quiet); font-size: 0.75rem; }
.periods { display: grid; grid-template-columns: 1fr 1fr; gap: 0.75rem; }

/* A list with less room, also beside an open job. */
@container list (max-width: 60rem) {
  .jobs .is-attempts { display: none; }
  .jobs .is-job > div { flex-wrap: wrap; gap: 0 0.75rem; }
  .jobs .is-job > div > .kind { flex: 1 0 100%; max-width: 100%; }
  .opened .is-submitted { display: none; }
}
@container fairlane (max-width: 62rem) {
  .split.opened { display: block; }
  .split.opened .list, :is(.activity, .finder, .reasons):has(~ .opened) { display: none; }
  .finder ~ .split.opened { border-top: 1px solid var(--_line); border-radius: calc(var(--_radius) + 4px); }
  .detail { border: 0; max-height: none; position: static; }
  .counts { padding-inline-end: 1.5rem; mask-image: linear-gradient(to right, #000 calc(100% - 1.75rem), transparent); }
  .count[aria-pressed="true"] { position: sticky; z-index: 1; inset-inline: 0.5rem 1.5rem;
    box-shadow: 0 0 0 0.5rem var(--_panel); }
  .fields { flex-wrap: wrap; overflow: hidden; }
  .fields .magnifier { display: none; }
  .fields label { flex-basis: 30%; margin: -1px 0 0 -1px; border: solid var(--_line); border-width: 1px 0 0 1px; }
}
@container fairlane (min-width: 42.01rem) and (max-width: 49rem) {
  .jobs :is(.is-tenant, .is-owner) { display: none; }
}
@container fairlane (max-width: 42rem) {
  .top { gap: 0.5rem; padding: 0 0.875rem; }
  .content { padding: 0.875rem; }
  main > .notice { margin-inline: 0.875rem; }
  .tabs button { padding: 0 0.5rem; }
  .tabs { gap: 0; margin-inline-start: -0.5rem; }
  .tabs [aria-current]::after { inset-inline: 0.5rem; }
  .fresh .keys-help, .age, slot[name="brand"], .is-tenant:has(i), .is-owner:has(i) { display: none !important; }
  .fresh button { white-space: nowrap; }
  .tool { width: 2.25rem; padding: 0; }
  .tool svg { display: block; margin: auto; }
  .tool span { display: none; }
  .activity { grid-template-columns: minmax(0, 1fr); gap: 0.25rem; }
  .activity figcaption { grid-row: auto; display: flex; flex-wrap: wrap; gap: 0 0.75rem; padding-bottom: 0.375rem; }
  .activity h2 { padding: 0; }
  .filters { flex-wrap: wrap; }
  .show-filters { display: block; flex: 1; }
  .filters:not(.open) .fields:not(:has(.used)), .filters:not(.open) label:not(.used) { display: none; }
  .fields { flex-basis: 100%; }
  .fields label { flex-basis: 100%; min-height: 2.75rem; }
  .fields label > span { flex-basis: 7rem; }
  thead { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
  tr { display: flex; flex-wrap: wrap; align-items: center; gap: 0.25rem 0.75rem; padding: 0.75rem 0.875rem;
    border-bottom: 1px solid var(--_line); }
  .jobs tbody tr:first-child { border-top: 1px solid var(--_line); }
  tbody tr:last-child { border-bottom: 0; }
  td, :is(th, td):first-child, :is(th, td):last-child { display: block; width: auto; height: auto; padding: 0; border: 0; text-align: start; }
  tr:has([aria-expanded="true"]) td:first-child { box-shadow: none; }
  .jobs .is-job { order: -1; flex: 1 1 calc(100% - 3rem); min-width: 0; }
  .jobs .is-choice { order: -2; }
  .jobs:has(.is-choice) .is-state { padding-inline-start: 2.125rem; }
  td:is(.is-choice, .is-state, .is-tenant, .is-owner, .is-when) { width: auto; }
  .is-job { flex: 1 1 100%; }
  .kind { max-width: 100%; font-size: 0.875rem; }
  .jobs .is-job > div { flex-wrap: wrap; gap: 0.125rem 0.625rem; }
  .is-job > div > .error { flex: 1 1 100%; -webkit-line-clamp: 2; }
  .is-when { margin-inline-start: auto; }
  .jobs .is-attempts { display: none; }
  .workers tr { display: grid; grid-template-columns: 1fr 1fr; gap: 0.625rem 1rem; }
  .workers td { padding-block: 0; }
  .workers td:last-child { grid-area: 1 / 2; }
  .workers td.end { text-align: end; }
  .workers td:is(:nth-child(3), :nth-child(4)) { grid-column: 1 / -1; }
  .loads { grid-template-columns: 1fr 1fr; }
  .load { max-width: none; }
  .chosen { bottom: 4.25rem; }
  .jobs .is-submitted, .pager :is(.rows, .page, .gap) { display: none; }
  .pager { padding: 0.5rem 0.875rem; }
  .pager nav { flex: 1; justify-content: end; }
  .pager .place { display: block; padding: 0 0.5rem; }
  .time, .order { flex: 1 1 100%; }
  .filters:not(.open) :is(.time:not(.used), .order) { display: none; }
  .order { display: flex; align-items: center; gap: 0.75rem; }
  .order select { flex: 1; }
  .times { position: static; margin-top: 0.5rem; box-shadow: none; border: 1px solid var(--_line); }
  .times, .dates { grid-template-columns: minmax(0, 1fr); }
  .dates { border-inline-start: 0; border-top: 1px solid var(--_line); }
}
@media (pointer: coarse) {
  button, input:not([type="checkbox"], [type="radio"]) { min-height: 2.75rem !important; }
  /* Phones zoom in on a field with smaller text. */
  :is(select, input:not([type="checkbox"], [type="radio"])) { font-size: 1rem; }
  .recurrence { grid-template-columns: repeat(auto-fit, minmax(8.5rem, 1fr)); }
  .recurrence > .wide:first-child { grid-column: 1 / -1; }
  :is(.kind, .copy) { min-height: 0 !important; }
}
/* A high-contrast theme takes away the backgrounds that say what is chosen and how much is done. */
@media (forced-colors: active) {
  :is(.count, .ready button)[aria-pressed="true"], .pager [aria-current], .days :checked + span,
  .tabs [aria-current]::after { forced-color-adjust: none; background: Highlight !important; }
  :is(.count, .ready button)[aria-pressed="true"], .count[aria-pressed="true"] *, .pager [aria-current],
  .days :checked + span { color: HighlightText !important; }
  .count[aria-pressed="true"] * { background: none !important; }
  .count[aria-pressed="true"] { box-shadow: none; }
  .chosen { border: 1px solid CanvasText; }
  tbody td:first-child { border-inline-start: 4px solid Canvas; }
  tr:has([aria-expanded="true"]) td:first-child { border-inline-start-color: Highlight; }
  progress { forced-color-adjust: none; outline: 1px solid CanvasText; background: Canvas; }
  progress::-webkit-progress-value { background: Highlight !important; }
  progress::-moz-progress-bar { background: Highlight !important; }
  .key::before, .age.live::before { forced-color-adjust: none; }
}
@media (prefers-reduced-motion: reduce) {
  *, ::before, ::after, progress::-webkit-progress-value { transition: none !important; }
}
`;

/** An app whose root text is smaller than this part of the browser's does not mean it to be read. */
const SMALLEST_PART = 0.75;

/**
 * The look for the page around it. Many apps write `html { font-size: 62.5% }`, so that 1rem is 10
 * pixels, and the sizes above would be too small to read there.
 * @param {ShadowRoot} root
 */
export function styleFor(root) {
  const probe = document.createElement("span");
  probe.style.font = "medium serif";
  root.append(probe);
  const usual = Number.parseFloat(getComputedStyle(probe).fontSize);
  probe.remove();
  const part = Number.parseFloat(getComputedStyle(document.documentElement).fontSize) / usual;
  return part < SMALLEST_PART
    ? STYLE.replace(/([\d.]{1,9})rem/g, (_, size) => `${Number(size) / part}rem`)
    : STYLE;
}
