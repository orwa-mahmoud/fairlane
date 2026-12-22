import { pathToFileURL } from "node:url";

import { defineCollection } from "astro:content";
import { glob, type Loader } from "astro/loaders";
import { z } from "astro/zod";

import { DOCUMENTS, siteAddress, type DocumentPage } from "./lib/documents";
import { repositoryPath, repositoryText } from "./lib/repository";
import { TOPICS, type Section } from "./lib/topics";

/** Take the wanted sections and point links to other documents at their pages. */
function forTheSite(markdown: string, { file, sections }: DocumentPage): string {
  const parts = markdown.replace(/^# .+\n+/, "").split(/^(?=## )/m);
  const heading = (part: string) => /^## (.+)$/m.exec(part)?.[1];
  const wanted = sections ? sections.map((name) => parts.find((part) => heading(part) === name)) : parts;
  if (wanted.includes(undefined)) throw new Error(`${file} has no section named ${sections}.`);
  const body = wanted.join("");
  // A page made of one section needs no heading for it, because its title says the same.
  const text = sections?.length === 1 ? body.replace(/^## .+\n+/, "") : body;
  return text.replace(/\]\(([^)\s]+)\)/g, (link, target: string) => {
    if (/^(https?:|mailto:|#)/.test(target)) return link;
    const address = siteAddress(target);
    if (!address) throw new Error(`${file} links to ${target}, which has no page on the site.`);
    return `](${address})`;
  });
}

const repositoryDocuments: Loader = {
  name: "repository-documents",
  async load({ store, renderMarkdown, generateDigest, watcher, logger }) {
    const load = async (page: DocumentPage) => {
      const body = forTheSite(await repositoryText(page.file), page);
      const { id, file, label, title, description } = page;
      store.set({
        id,
        data: { file, label, title, description },
        body,
        rendered: await renderMarkdown(body, { fileURL: pathToFileURL(repositoryPath(page.file)) }),
        digest: generateDigest(body + title + description),
      });
    };
    store.clear();
    await Promise.all(DOCUMENTS.map(load));
    for (const page of DOCUMENTS) {
      const path = repositoryPath(page.file);
      watcher?.add(path);
      watcher?.on("change", (changed) => {
        if (changed === path) load(page).catch((error: Error) => logger.error(error.message));
      });
    }
  },
};

const docs = defineCollection({
  loader: repositoryDocuments,
  schema: z.object({
    file: z.string(),
    label: z.string(),
    title: z.string(),
    description: z.string(),
  }),
});

const articles = (section: Section) =>
  z.object({
    order: z.number(),
    topic: z.enum(Object.keys(TOPICS[section]) as [string, ...string[]]),
    label: z.string(),
    title: z.string(),
    description: z.string(),
    answer: z.string(),
  });

const features = defineCollection({
  loader: glob({ base: "./src/content/features", pattern: "*.md" }),
  /** `elsewhere` says what the closest thing in other queues is. */
  schema: articles("Features").extend({ elsewhere: z.string().optional() }),
});

const guides = defineCollection({
  loader: glob({ base: "./src/content/guides", pattern: "*.md" }),
  schema: articles("Guides"),
});

const databases = defineCollection({
  loader: glob({ base: "./src/content/databases", pattern: "*.md" }),
  schema: z.object({
    order: z.number(),
    label: z.string(),
    title: z.string(),
    description: z.string(),
    answer: z.string(),
    install: z.string(),
    url: z.string(),
    wake: z.string(),
  }),
});

export const collections = { docs, features, guides, databases };
