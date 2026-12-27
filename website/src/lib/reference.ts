/** The reference, written from the package by tools/site_reference.py, and the pages it is shown on. */

import data from "../data/reference.json";
import type { Page } from "./pages";

export interface Item {
  name: string;
  text: string;
  type?: string;
  value?: string;
  default?: string;
  variable?: string;
}

export interface Method {
  name: string;
  text: string[];
  signature?: string;
  type?: string;
  arguments?: Item[];
}

export interface Type {
  name: string;
  text: string[];
  signature?: string;
  members?: Item[];
  fields?: Item[];
  attributes?: Item[];
  methods?: Method[];
}

export interface Option extends Item {
  required: boolean;
  choices?: string[];
}

export interface Command {
  name: string;
  text: string[];
  options: Option[];
}

export const REFERENCE_HUB: Page = {
  route: "/docs/reference/",
  title: "Fairlane reference: every method and option",
  label: "Reference",
  description:
    "The complete reference of Fairlane: every method, option, default, job state, setting, error and command, written from the code of the release.",
  group: "Reference",
  sources: ["website/src/data/reference.json"],
};

interface Part {
  id: string;
  label: string;
  title: string;
  description: string;
  lead: string;
  /** The types and functions on the page, in order. The errors and commands have pages of their own. */
  names?: string[];
}

export const PARTS: Part[] = [
  {
    id: "client",
    label: "Client",
    title: "Client reference: submit and manage jobs",
    description:
      "Every method of the Fairlane client: connect, enqueue, wait, explain, cancel, retry, resolve, schedule and clean up, with arguments and defaults.",
    lead: "The client submits jobs, reads them back and acts on them. One client serves a whole process.",
    names: ["Client", "All", "Submitted", "RunNow", "Retention", "Cleanup", "TenantDeletion", "TenantGuard"],
  },
  {
    id: "jobs",
    label: "Jobs and states",
    title: "Job reference: fields, states and history",
    description:
      "What a stored job holds: its submission, state, attempts, lease and outcome, the entries of its history and every reason why it can wait.",
    lead: "What the client returns when you read a job, its history or the reason why it waits.",
    names: ["Job", "JobState", "JobPage", "JobSort", "JobSubmission", "Outcome", "ErrorCode", "Lease", "HistoryEntry", "JobEvent", "Progress", "Explanation", "WaitReason", "Resolution", "JobChange", "Activity"],
  },
  {
    id: "handlers",
    label: "Handlers",
    title: "Handler reference: jobs, retries and steps",
    description:
      "Register a job with its lane, priority, CPU, memory, retries and timeout, and use the context a handler gets: steps, keys and database operations.",
    lead: "How to register a kind of job, and what its handler can ask of the worker.",
    names: ["JobRegistry", "JobContext", "ComputeContext", "Lane", "Profile", "Resources", "RetryPolicy"],
  },
  {
    id: "workers",
    label: "Workers",
    title: "Worker reference: options, policy and reports",
    description:
      "Every option of a Fairlane worker: its settings, your own order, the limits and weight of each tenant, priority aging, metrics and what it reports.",
    lead: "What a worker may use, which lanes it serves and how it shares its room.",
    names: ["Worker", "SchedulingPolicy", "TenantRule", "WaitingJob", "Capacity", "Mode", "Deployment", "Metrics", "OpenTelemetry", "StoredWorker", "WorkerReport", "WorkerHealth"],
  },
  {
    id: "capacity",
    label: "Size of a worker",
    title: "Capacity reference: demand and suggested size",
    description:
      "What Client.capacity returns: what each kind of job did, how full the workers are, what holds the queue back and the size that would fit.",
    lead: "What the client returns when you ask which size fits the work that was seen.",
    names: ["CapacityReport", "Demand", "KindSeen", "TimeSeen", "WaitingSeen", "WorkerSeen", "QueueLimit", "LimitReason", "Suggestion", "AskedSize"],
  },
  {
    id: "brokers",
    label: "Brokers",
    title: "Bridge reference: brokers, routes and events",
    description:
      "How to connect a message broker to Fairlane: the bridge, intakes, routes and envelopes, and the settings for RabbitMQ, Kafka, Amazon SQS and NATS.",
    lead: "A bridge turns messages into jobs and tells others how jobs ended. Import the settings of a broker from fairlane.brokers.",
    names: ["Bridge", "Intake", "Route", "Envelope", "Delivery", "RefusedMessage", "RefusalReason", "Publish", "StoredEvent", "EventState", "RabbitMQ", "RabbitQueue", "RabbitBinding", "RabbitExchange", "Kafka", "KafkaSubscription", "KafkaTopic", "Sqs", "SqsQueue", "Nats", "JetStreamConsumer", "JetStreamSubject", "MemoryBroker", "MemoryQueue", "MemoryTopic"],
  },
  {
    id: "schedules",
    label: "Schedules",
    title: "Schedule reference: rules and missed runs",
    description:
      "The types behind recurring jobs in Fairlane: the schedule, its cron rule and time zone, what happens to missed runs and how to preview the next ones.",
    lead: "Recurring jobs. Save them with Client.schedule and see their next runs with preview.",
    names: ["Schedule", "Missed", "StoredSchedule", "Recurrence", "preview"],
  },
  {
    id: "admin-page",
    label: "Admin page",
    title: "Admin page reference: mounting and actions",
    description:
      "How to mount the Fairlane admin page and its API in an ASGI app: the fairlane_ui function, the guard it asks, every action and the request it passes on.",
    lead: "Import these from fairlane.ui. The guard is a function of yours that decides about every request.",
    names: ["fairlane_ui", "Action", "Live", "Request"],
  },
  {
    id: "settings",
    label: "Settings",
    title: "Settings reference: limits and intervals",
    description:
      "Every setting of Fairlane with its default and environment variable: payload size, connection pool, leases, polling, reports and shutdown.",
    lead: "Settings are shared by clients, workers and the command line. A value in code wins over its variable.",
    names: ["Settings"],
  },
  {
    id: "errors",
    label: "Errors",
    title: "Error reference: what Fairlane raises",
    description:
      "Every error that Fairlane raises, what it means and which more general error it belongs to, so that you can catch exactly what you can handle.",
    lead: "All errors are in fairlane.errors. Catch a general one to catch every error of its kind.",
  },
  {
    id: "command-line",
    label: "Command line",
    title: "Command reference: the fairlane command",
    description:
      "Every command of the fairlane program with its arguments, options and defaults: migrate, worker, enqueue, explain, retry, resolve, cleanup and more.",
    lead: "The fairlane command creates the tables, runs workers and operates a queue.",
  },
];

const types = data.types as Type[];
export const errors = data.errors as { name: string; base: string; text: string[] }[];
/** The command line's help has no capitals and full stops, as is usual there. */
const sentence = (text: string) => text.replace(/^[a-z]/, (first) => first.toUpperCase()).replace(/\.?$/, ".");
export const commands = (data.commands as Command[]).map(({ name, text, options }): Command => ({
  name,
  text: text.map(sentence),
  options: options.map((option) => ({ ...option, text: sentence(option.text) })),
}));
const functions = data.functions as Method[];

export const slug = (name: string) => name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

export const referencePage = ({ id, label, title, description }: Part): Page => ({
  route: `/docs/reference/${id}/`,
  title,
  label,
  description,
  group: "Reference",
  sources: ["website/src/data/reference.json"],
});

export function typesOf({ names = [] }: Part): Type[] {
  return names.map((name) => {
    const found = types.find((type) => type.name === name) ?? functions.find((item) => item.name === name);
    if (!found) throw new Error(`The reference has no ${name}.`);
    return found;
  });
}

/** Where each type, method and error is explained. */
const places = new Map<string, string>();
for (const part of PARTS) {
  const page = `/docs/reference/${part.id}/`;
  for (const { name, methods = [] } of typesOf(part)) {
    places.set(name, `${page}#${slug(name)}`);
    for (const method of methods) {
      const anchor = slug(`${name}-${method.name}`);
      places.set(`${name}.${method.name}`, `${page}#${anchor}`);
    }
  }
}
for (const { name } of errors) places.set(name, `/docs/reference/errors/#${slug(name)}`);
for (const { name } of types) if (!places.has(name)) throw new Error(`No page of the reference shows ${name}.`);

const escaped = (text: string) => text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
const unescaped = (text: string) => text.replaceAll("&lt;", "<").replaceAll("&gt;", ">").replaceAll("&amp;", "&");

/** Code in which every name the reference explains is a link. */
export function code(text: string, here = ""): string {
  const linked = escaped(text).replace(/[A-Z]\w+/g, (name) => {
    const place = places.get(name);
    return place && name !== here ? `<a href="${place}">${name}</a>` : name;
  });
  return `<code>${linked}</code>`;
}

/** A docstring as HTML. */
export function prose(text: string, here = ""): string {
  return escaped(text)
    .split(/``([^`]+)``/)
    .map((piece, index) => (index % 2 ? code(unescaped(piece), here) : piece))
    .join("");
}

/** A page as Markdown, for readers that are programs. */
export function asMarkdown(part: Part): string {
  const row = ({ name, type, value, default: usual, text }: Item) => {
    const meaning = type || value;
    const kind = meaning ? `: \`${meaning}\`` : "";
    const otherwise = usual ? `, default \`${usual}\`` : "";
    return `- \`${name}\`${kind}${otherwise}. ${text}`;
  };
  const block = (lines: string[]) => lines.filter(Boolean).join("\n\n");
  const call = (signature?: string) => (signature ? `\`\`\`python\n${signature}\n\`\`\`` : "");
  const rows = (items: Item[] = []) => items.map(row).join("\n");
  if (part.id === "errors") return errors.map(({ name, base, text }) => `- \`${name}\` (\`${base}\`). ${text.join(" ")}`).join("\n");
  if (part.id === "command-line") return block(commands.map(({ name, text, options }) => block([`## ${name}`, text.join(" "), rows(options)])));
  return block(
    typesOf(part).map((type) =>
      block([
        `## ${type.name}`,
        call(type.signature),
        ...type.text,
        rows(type.members),
        rows(type.fields),
        rows(type.attributes),
        ...(type.methods ?? []).map((method) =>
          block([`### ${type.name}.${method.name}`, call(method.signature), ...method.text, rows(method.arguments)]),
        ),
      ]),
    ),
  );
}
