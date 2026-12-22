import { allPages, HOME, type Page } from "../lib/pages";
import { ORIGIN, REPOSITORY } from "../site.mjs";

const GROUPS: Page["group"][] = ["Features", "Documentation", "Reference", "Guides", "Databases", "Project"];

export async function GET() {
  const pages = await allPages();
  const sections = GROUPS.map((group) => {
    const lines = pages
      .filter((page) => page.group === group)
      .map(({ title, route, description }) => `- [${title}](${ORIGIN}${route}): ${description}`);
    return `## ${group}\n\n${lines.join("\n")}`;
  });
  return new Response(
    `# Fairlane\n\n> ${HOME.description}\n\nSource code: ${REPOSITORY}\nEverything on one page: ${ORIGIN}/llms-full.txt\n\n${sections.join("\n\n")}\n`,
  );
}
