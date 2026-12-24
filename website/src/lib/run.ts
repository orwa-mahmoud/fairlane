/** The recorded run, arranged in the slots of each lane. */

import recorded from "../data/run.json";

type Run = (typeof recorded.runs)[number];

const LANES = [
  { id: "interactive", label: "Quick replies", about: "someone is waiting" },
  { id: "standard", label: "Exports", about: "can take a moment" },
  { id: "heavy", label: "Long report", about: "takes seconds" },
] as const;

/** Put each job on the first row that is free when it starts. */
function rows(runs: Run[]): Run[][] {
  const taken: Run[][] = [];
  for (const run of runs) {
    const free = taken.find((row) => (row.at(-1)?.ended ?? 0) <= run.started);
    if (free) free.push(run);
    else taken.push([run]);
  }
  return taken;
}

const inLane = (lane: string) => recorded.runs.filter((run) => run.lane === lane);
const waited = (run: Run) => Math.round((run.started - run.submitted) * 1000);

export const { version, database, seconds, slots, backlog, lanes: setting } = recorded;
export const lanes = LANES.map((lane) => ({ ...lane, rows: rows(inLane(lane.id)) }));
/** The recorded tenants, under names that a visitor understands without the documentation. */
export const companies = [
  { tenant: "acme", name: "Company A" },
  { tenant: "globex", name: "Company B" },
  { tenant: "initech", name: "Company C" },
] as const;
const company = (tenant: string) => companies.find((one) => one.tenant === tenant)?.name;

const replies = inLane("interactive").map(waited);
const other = inLane("standard").find(({ tenant }) => tenant !== "acme");
const report = inLane("heavy")[0];
if (!other || !report) throw new Error("The recorded run lacks a job that the home page describes.");

export const facts = {
  replies: { count: replies.length, fastest: Math.min(...replies), slowest: Math.max(...replies) },
  export: {
    company: company(other.tenant),
    waited: waited(other),
    ahead:
      backlog -
      inLane("standard").filter(({ tenant, started }) => tenant === "acme" && started < other.started)
        .length,
  },
  report: {
    company: company(report.tenant),
    waited: waited(report),
  },
};
