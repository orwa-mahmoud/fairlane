/** The repository's own documents and the pages they become. */

import { repositoryText } from "./repository";

export interface DocumentPage {
  id: string;
  /** The path of the source below the repository's root. */
  file: string;
  /** Only these second-level sections. All of them when omitted. */
  sections?: string[];
  /** A complete program that ends the page. */
  program?: ExampleProgram;
  label: string;
  title: string;
  description: string;
}

export const DOCUMENTS: DocumentPage[] = [
  {
    id: "quickstart",
    file: "README.md",
    sections: ["Quickstart"],
    label: "Quickstart",
    title: "Quickstart: run your first background job",
    description:
      "Install Fairlane, submit a job from an asyncio program, run a worker and read the result from your own database. SQLite needs nothing else.",
  },
  {
    id: "jobs",
    file: "docs/jobs.md",
    label: "Writing jobs",
    title: "Writing jobs: transactions, retries and schedules",
    description:
      "Register and submit jobs, enqueue inside your own transaction, set retries, protect steps that must not repeat, run CPU work and schedule recurring jobs.",
  },
  {
    id: "workers",
    file: "docs/workers.md",
    label: "Running workers",
    title: "Running workers: lanes, limits and shutdown",
    description:
      "Say how many jobs run at once or how much CPU and memory they get, keep room for urgent lanes, limit each tenant, and stop without losing work.",
  },
  {
    id: "operations",
    file: "docs/operations.md",
    label: "Operating a queue",
    title: "Operating a queue: find and repair failed jobs",
    description:
      "Find out why a job is waiting, retry failed work, resolve uncertain effects, clean up old rows and upgrade, with the fairlane command.",
  },
  {
    id: "brokers",
    file: "docs/brokers.md",
    label: "Message brokers",
    title: "Message brokers: messages in, events out",
    description:
      "Turn messages from RabbitMQ, Kafka, Amazon SQS or NATS into jobs and tell others how jobs ended: routes, repeated and refused messages, events.",
  },
  {
    id: "rabbitmq",
    file: "docs/rabbitmq.md",
    program: { file: "examples/rabbitmq.py", title: "The whole program" },
    label: "RabbitMQ",
    title: "RabbitMQ: queues in, exchange out",
    description:
      "Connect Fairlane to RabbitMQ: exchanges, queues and bindings, the rights a user needs, refused messages, outages and the settings that matter.",
  },
  {
    id: "kafka",
    file: "docs/kafka.md",
    program: { file: "examples/kafka.py", title: "The whole program" },
    label: "Apache Kafka",
    title: "Apache Kafka: records in, events out",
    description:
      "Connect Fairlane to Apache Kafka: groups, partitions and order, the rights a user needs, lag, retention, replay from an offset and outages.",
  },
  {
    id: "sqs",
    file: "docs/sqs.md",
    program: { file: "examples/sqs.py", title: "The whole program" },
    label: "Amazon SQS",
    title: "Amazon SQS: standard and FIFO queues",
    description:
      "Connect Fairlane to Amazon SQS: standard and FIFO queues, the smallest IAM policy, credentials, dead-letter queues, redrive and requests per job.",
  },
  {
    id: "nats",
    file: "docs/nats.md",
    program: { file: "examples/jetstream.py", title: "The whole program" },
    label: "NATS JetStream",
    title: "NATS JetStream: streams and consumers",
    description:
      "Connect Fairlane to NATS JetStream: create streams and a consumer, the rights a user needs, expiry and replay, order, outages and what to watch.",
  },
  {
    id: "databases",
    file: "docs/databases.md",
    label: "Databases and Redis",
    title: "Databases and Redis: connections and transactions",
    description:
      "How Fairlane uses connections, pools and your transactions on SQLite, PostgreSQL, MySQL and SQL Server, and what optional Redis wake-ups add.",
  },
  {
    id: "performance",
    file: "docs/performance.md",
    label: "Performance",
    title: "Performance: measured latency and throughput",
    description:
      "Measured start delays, throughput, deep queues and mixed load on SQLite, PostgreSQL, MySQL and SQL Server, and how to repeat the measurements.",
  },
  {
    id: "compatibility",
    file: "docs/releasing.md",
    sections: ["What a version promises", "Tables"],
    label: "Compatibility",
    title: "Compatibility: what a Fairlane version promises",
    description:
      "What semantic versioning covers in Fairlane, which parts are public, how table upgrades work and how to go back to an earlier release.",
  },
  {
    id: "changelog",
    file: "CHANGELOG.md",
    label: "Changelog",
    title: "Changelog: what each Fairlane release contains",
    description:
      "Every release of Fairlane with the features, fixes and verified databases and Python versions that it brings.",
  },
];

export interface ExampleProgram {
  file: string;
  title: string;
}

export const EXAMPLES: ExampleProgram[] = [
  { file: "examples/tenants.py", title: "Let a second tenant pass a backlog" },
  { file: "examples/transaction.py", title: "Store an order and its job together" },
  { file: "examples/progress.py", title: "Show how far a running job is" },
  { file: "examples/without_tenants.py", title: "Mix jobs of the system with jobs of companies" },
  { file: "examples/reports.py", title: "Keep replies fast while reports run" },
  { file: "examples/recovery.py", title: "Repair failed and uncertain jobs" },
];

export const EXAMPLES_INTRO =
  "Each program is complete. Install Fairlane, save the file and run it. It uses SQLite, so it needs no server. The guide of each message broker ends with a program for that broker.";

/** An example program, introduced by its own docstring so that the text exists once. */
export interface Program {
  id: string;
  title: string;
  about: string;
  command: string;
  code: string;
}

export async function programOf({ file, title }: ExampleProgram): Promise<Program> {
  const source = await repositoryText(file);
  const docstring = /^"""([\s\S]*?)"""\n+/.exec(source);
  if (!docstring?.[1]) throw new Error(`${file} does not start with a docstring.`);
  const [about = "", command = ""] = docstring[1].trim().split("\n\n");
  return {
    id: programName(file),
    title,
    about,
    command: command.replace("examples/", ""),
    code: source.slice(docstring[0].length).trimEnd(),
  };
}

export const examplePrograms = () => Promise.all(EXAMPLES.map(programOf));

const programName = (file: string) => file.replace(/^.*\/|\.py$/g, "");

const heading = (section: string) => section.toLowerCase().replaceAll(" ", "-");

/** Where a link inside the repository leads on the site. */
export function siteAddress(target: string): string | undefined {
  const [path = "", anchor] = target.split("#");
  const name = path.replace(/^(\.\.\/|\.\/)+/, "");
  const place = (id: string | undefined) => (id ? `#${id}` : "");
  const below = (id: string) => `/docs/${id}/${place(anchor)}`;
  if (name === "README.md") return "/";
  if (name.startsWith("images/")) return `/${name}`;
  if (name === "examples" || name.startsWith("examples/")) {
    const guide = DOCUMENTS.find(({ program }) => program?.file === name);
    return guide ? `/docs/${guide.id}/#${programName(name)}` : `/docs/examples/${place(programName(name))}`;
  }
  const page = DOCUMENTS.find(
    ({ file, sections }) =>
      (file === name || file === `docs/${name}`) &&
      (!sections || sections.some((section) => heading(section) === anchor)),
  );
  return page && below(page.id);
}
