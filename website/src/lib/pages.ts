/** Every page of the site, for the sitemap, llms.txt, navigation and structured data. */

import { execFileSync } from "node:child_process";

import { getCollection } from "astro:content";

import { DOCUMENTS, EXAMPLES } from "./documents";
import { PARTS, REFERENCE_HUB, referencePage } from "./reference";
import { REPOSITORY_ROOT } from "./repository";
import { TOPICS, type Section } from "./topics";

export interface Page {
  route: string;
  title: string;
  label: string;
  description: string;
  group: "Start" | "Documentation" | "Reference" | Section | "Databases" | "Project";
  /** The part of its section that a feature or a guide belongs to. */
  topic?: string;
  /** The files whose last change is the page's. */
  sources: string[];
}

export const HOME: Page = {
  route: "/",
  title: "Fairlane: Python background jobs, fair to every tenant",
  label: "Fairlane",
  description:
    "A multi-tenant job queue for Python and asyncio. Limits for each tenant and room for urgent work. Runs on PostgreSQL, MySQL, SQL Server or SQLite.",
  group: "Start",
  sources: ["website/src/pages/index.astro", "website/src/data/run.json"],
};

export const DOCS_HUB: Page = {
  route: "/docs/",
  title: "Fairlane documentation",
  label: "Documentation",
  description:
    "Start with the quickstart, then read how to write jobs, run workers, operate a queue, use each database and measure performance.",
  group: "Documentation",
  sources: ["website/src/pages/docs/index.astro", "website/src/lib/documents.ts"],
};

export const EXAMPLES_PAGE: Page = {
  route: "/docs/examples/",
  title: "Examples: complete Fairlane programs",
  label: "Examples",
  description:
    "Complete Python programs: two tenants on one worker, an order and its job in one transaction, progress, fast replies beside heavy reports, and repairs.",
  group: "Documentation",
  sources: EXAMPLES.map(({ file }) => file),
};

export const FEATURES_HUB: Page = {
  route: "/features/",
  title: "Fairlane features",
  label: "Features",
  description:
    "Limits and turns for tenants, room for urgent work, CPU and memory, uncertain jobs, steps, schedules, history and more, each explained on its own page.",
  group: "Features",
  sources: ["website/src/content/features"],
};

export const GUIDES_HUB: Page = {
  route: "/guides/",
  title: "Guides to background jobs in Python",
  label: "Guides",
  description:
    "Guides to background jobs in Python: choosing a queue, FastAPI, SQLAlchemy, pytest, failed jobs, memory, cron, webhooks, email, reports and AI calls.",
  group: "Guides",
  sources: ["website/src/content/guides"],
};

export const DATABASES_HUB: Page = {
  route: "/databases/",
  title: "Python job queue on four SQL databases",
  label: "Databases",
  description:
    "Run asyncio background jobs on PostgreSQL, MySQL, SQL Server or SQLite. Compare installation, wake-ups, transactions and measured start times.",
  group: "Databases",
  sources: ["website/src/content/databases"],
};

export const FAQ_PAGE: Page = {
  route: "/faq/",
  title: "Questions about Fairlane",
  label: "Questions",
  description:
    "Short answers about brokers, Redis, delivery guarantees, tenants, sync code, database load, supported versions and what Fairlane does not do.",
  group: "Project",
  sources: ["website/src/lib/questions.ts"],
};

export const PRIVACY_PAGE: Page = {
  route: "/privacy/",
  title: "Privacy on the Fairlane website",
  label: "Privacy",
  description:
    "What this website measures, which services process it and what they store. The Fairlane library itself sends nothing to anyone.",
  group: "Project",
  sources: ["website/src/pages/privacy.astro"],
};

/** The last part of a feature page: the closest thing in other queues. */
export const inOtherQueues = (elsewhere: string) => ({
  slug: "in-other-queues",
  heading: "In other queues",
  text: `${elsewhere} The [comparison](/guides/choose-a-job-queue/) names the queues, their versions and the day they were checked.`,
});

const byOrder = (a: { data: { order: number } }, b: { data: { order: number } }) =>
  a.data.order - b.data.order;

async function inSection(group: Section, collection: "features" | "guides"): Promise<Page[]> {
  const topics = Object.keys(TOPICS[group]);
  const place = ({ data }: { data: { topic: string } }) => topics.indexOf(data.topic);
  const entries = (await getCollection(collection)).sort((a, b) => place(a) - place(b) || byOrder(a, b));
  return entries.map(({ id, data: { title, label, description, topic } }) => ({
    title,
    label,
    description,
    route: `/${collection}/${id}/`,
    group,
    topic,
    sources: [`website/src/content/${collection}/${id}.md`],
  }));
}

export async function allPages(): Promise<Page[]> {
  const databases = (await getCollection("databases")).sort(byOrder);
  const pick = ({ title, label, description }: Pick<Page, "title" | "label" | "description">) => ({
    title,
    label,
    description,
  });
  return [
    HOME,
    FEATURES_HUB,
    ...(await inSection("Features", "features")),
    DOCS_HUB,
    ...DOCUMENTS.map(
      (document): Page => ({
        ...pick(document),
        route: `/docs/${document.id}/`,
        group: "Documentation",
        sources: [document.file, ...(document.program ? [document.program.file] : [])],
      }),
    ),
    EXAMPLES_PAGE,
    REFERENCE_HUB,
    ...PARTS.map(referencePage),
    GUIDES_HUB,
    ...(await inSection("Guides", "guides")),
    DATABASES_HUB,
    ...databases.map(
      ({ id, data }): Page => ({
        ...pick(data),
        route: `/databases/${id}/`,
        group: "Databases",
        sources: [`website/src/content/databases/${id}.md`],
      }),
    ),
    FAQ_PAGE,
    PRIVACY_PAGE,
  ];
}

/** The pages of each topic of a section, with the topic's name. */
export async function topicsOf(section: Section): Promise<{ id: string; name: string; pages: Page[] }[]> {
  const pages = (await allPages()).filter(({ group }) => group === section);
  return Object.entries(TOPICS[section]).map(([id, name]) => ({
    id,
    name,
    pages: pages.filter(({ topic }) => topic === id),
  }));
}

/** The day a page last changed, from the history of its sources. */
export function modified({ sources }: Page): string {
  const day = execFileSync("git", ["log", "-1", "--format=%cs", "--", ...sources], {
    cwd: REPOSITORY_ROOT,
    encoding: "utf8",
  }).trim();
  return day || new Date().toISOString().slice(0, 10);
}
