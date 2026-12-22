import { getCollection } from "astro:content";

import { HOME } from "../lib/pages";
import { ORIGIN } from "../site.mjs";

export async function GET() {
  const entries = [
    ...(await getCollection("docs")).map((entry) => ({ ...entry, route: `/docs/${entry.id}/` })),
    ...(await getCollection("features")).map((entry) => ({ ...entry, route: `/features/${entry.id}/` })),
    ...(await getCollection("guides")).map((entry) => ({ ...entry, route: `/guides/${entry.id}/` })),
    ...(await getCollection("databases")).map((entry) => ({ ...entry, route: `/databases/${entry.id}/` })),
  ];
  const texts = entries.map(({ data, body, route }) => {
    const answer = "answer" in data ? `${data.answer}\n\n` : "";
    const text = (body ?? "").replace(/\]\(\//g, `](${ORIGIN}/`);
    return `# ${data.title}\n\n${ORIGIN}${route}\n\n${answer}${text.trim()}`;
  });
  return new Response(`${HOME.title}\n\n${HOME.description}\n\n${texts.join("\n\n---\n\n")}\n`);
}
