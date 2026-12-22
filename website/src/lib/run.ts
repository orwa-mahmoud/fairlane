/** The recorded run, arranged in the slots of each lane. */

import recorded from "../data/run.json";

type Run = (typeof recorded.runs)[number];

const LANES = [
  { id: "interactive", label: "Interactive" },
  { id: "standard", label: "Standard" },
  { id: "heavy", label: "Heavy" },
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

export const { version, database, seconds, slots, backlog } = recorded;
export const lanes = LANES.map((lane) => ({ ...lane, rows: rows(inLane(lane.id)) }));
export const tenants = ["acme", "globex", "initech"] as const;

const replies = inLane("interactive").map(waited);
const other = inLane("standard").find(({ tenant }) => tenant !== "acme");
const report = inLane("heavy")[0];
if (!other || !report) throw new Error("The recorded run lacks a job that the home page describes.");

export const facts = {
  replies: { count: replies.length, fastest: Math.min(...replies), slowest: Math.max(...replies) },
  export: {
    tenant: other.tenant,
    waited: waited(other),
    ahead:
      backlog -
      inLane("standard").filter(({ tenant, started }) => tenant === "acme" && started < other.started)
        .length,
  },
  report: {
    tenant: report.tenant,
    waited: waited(report),
    seconds: (report.ended - report.started).toFixed(1),
  },
};
