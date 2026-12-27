import { getCollection } from "astro:content";

import { DOCUMENTS, examplePrograms, EXAMPLES_INTRO, type Program, programOf } from "../lib/documents";
import { withOrigin } from "../lib/markdown";
import {
  allPages,
  DATABASES_HUB,
  DOCS_HUB,
  EXAMPLES_PAGE,
  FAQ_PAGE,
  FEATURES_HUB,
  GUIDES_HUB,
  HOME,
  inOtherQueues,
  PRIVACY_PAGE,
} from "../lib/pages";
import { QUESTIONS } from "../lib/questions";
import { asMarkdown, PARTS, REFERENCE_HUB, referencePage } from "../lib/reference";
import { ORIGIN } from "../site.mjs";

/** Pages that only list other pages, or speak about the website rather than Fairlane. llms.txt lists them. */
const WITHOUT_TEXT = new Set(
  [HOME, FEATURES_HUB, DOCS_HUB, REFERENCE_HUB, GUIDES_HUB, DATABASES_HUB, PRIVACY_PAGE].map(({ route }) => route),
);

const fence = (lang: string, code: string) => `\`\`\`${lang}\n${code}\n\`\`\``;

const asText = ({ title, about, command, code }: Program) => [
  `## ${title}`,
  about,
  fence("sh", command),
  fence("python", code),
];

/** The text of every page that has its own, by route. */
async function texts(): Promise<Map<string, string>> {
  const guides = await Promise.all(
    DOCUMENTS.map(async ({ id, program }) => [`/docs/${id}/`, program ? asText(await programOf(program)) : []] as const),
  );
  const ending = new Map<string, string[]>(guides);
  const articles = await Promise.all(
    (["docs", "features", "guides", "databases"] as const).map(async (collection) =>
      (await getCollection(collection)).map(({ id, data, body = "" }) => {
        const answer = "answer" in data ? data.answer : "";
        const elsewhere = "elsewhere" in data && data.elsewhere ? inOtherQueues(data.elsewhere) : undefined;
        const closing = elsewhere ? `## ${elsewhere.heading}\n\n${elsewhere.text}` : "";
        return [`/${collection}/${id}/`, [answer, body.trim(), closing, ...(ending.get(`/${collection}/${id}/`) ?? [])]] as const;
      }),
    ),
  );
  const programs = (await examplePrograms()).flatMap(asText);
  const questions = QUESTIONS.flatMap(({ question, answer }) => [`## ${question}`, answer]);
  const reference = PARTS.map((part) => [referencePage(part).route, [part.lead, asMarkdown(part)]] as const);
  return new Map(
    [
      ...articles.flat(),
      ...reference,
      [EXAMPLES_PAGE.route, [EXAMPLES_INTRO, ...programs]] as const,
      [FAQ_PAGE.route, questions] as const,
    ].map(([route, parts]) => [route, parts.filter(Boolean).join("\n\n")]),
  );
}

export async function GET() {
  const text = await texts();
  const pages = (await allPages()).filter(({ route }) => !WITHOUT_TEXT.has(route));
  const sections = pages.map(({ title, route }) => {
    const body = text.get(route);
    if (!body) throw new Error(`llms-full.txt has no text for ${route}. Add it in src/pages/llms-full.txt.ts.`);
    return `# ${title}\n\n${ORIGIN}${route}\n\n${withOrigin(body)}`;
  });
  return new Response(`${HOME.title}\n\n${HOME.description}\n\n${sections.join("\n\n---\n\n")}\n`);
}
