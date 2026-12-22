/**
 * Checks the finished site as a visitor and a search engine meet it.
 *
 * With --release it also refuses a site that would go out without its analytics.
 */

import { existsSync } from "node:fs";
import { readFile, stat } from "node:fs/promises";

import { ANALYTICS, ORIGIN } from "../src/site.mjs";
import { builtPages, DIST, indexNowKey, plain, ROOT } from "./pages.mjs";

const MOST_HTML_KB = 200;
const problems = [];
const pages = await builtPages();
const routes = new Map(pages.map(({ route, html }) => [route, html]));
const ids = new Map(pages.map(({ route, html }) => [route, new Set([...html.matchAll(/\sid="([^"]+)"/g)].map(([, id]) => id))]));
const cards = JSON.parse(await readFile(new URL("src/data/cards.json", ROOT), "utf8"));
const linked = new Set(["/", "/404.html"]);
const seen = { title: new Map(), description: new Map() };

function once(kind, value, route) {
  if (seen[kind].has(value)) problems.push(`${route} has the same ${kind} as ${seen[kind].get(value)}.`);
  seen[kind].set(value, route);
}

for (const { route, html } of pages) {
  const problem = (text) => problems.push(`${route} ${text}`);
  const find = (pattern) => plain(pattern.exec(html)?.[1] ?? "");
  const title = find(/<title>([^<]*)<\/title>/);
  const description = find(/<meta name="description" content="([^"]*)"/);
  if (title.length < 15 || title.length > 65) problem(`has a title of ${title.length} characters.`);
  if (description.length < 70 || description.length > 160) problem(`has a description of ${description.length} characters.`);
  once("title", title, route);
  once("description", description, route);
  if ((html.match(/<h1[\s>]/g) ?? []).length !== 1) problem("does not have exactly one main heading.");
  if (html.length > MOST_HTML_KB * 1024) problem(`is ${Math.round(html.length / 1024)} KB large.`);
  if (/<img(?![^>]*\salt=)/.test(html)) problem("has a picture without a description.");
  if (/<script(?![^>]*\ssrc=)(?![^>]*ld\+json)/.test(html)) problem("has an inline script, which the security policy blocks.");

  for (const [, json] of html.matchAll(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/g)) JSON.parse(json);

  if (route !== "/404.html") {
    if (find(/<link rel="canonical" href="([^"]*)"/) !== ORIGIN + route) problem("names another address as its own.");
    const card = find(/<meta property="og:image" content="([^"]*)"/).replace(ORIGIN, "");
    if (!existsSync(new URL(`.${card}`, DIST))) problem(`has no card ${card}. Run npm run cards.`);
    if (cards[route] !== find(/<meta property="og:title" content="([^"]*)"/)) problem("has an outdated card. Run npm run cards.");
  }

  // Only tags, because the text of an example may hold an address of its own.
  const tags = [...html.matchAll(/<[a-z](?:"[^"]*"|[^">])*>/g)].join(" ");
  for (const [, address] of tags.matchAll(/\s(?:href|src)="([^"]+)"/g)) {
    const url = new URL(plain(address), ORIGIN + route);
    if (url.origin !== ORIGIN) continue;
    const anchor = decodeURIComponent(url.hash.slice(1));
    if (routes.has(url.pathname)) {
      if (url.pathname !== route) linked.add(url.pathname);
      if (anchor && !ids.get(url.pathname).has(anchor)) problem(`links to ${url.pathname}#${anchor}, which has no such part.`);
    } else if (!existsSync(new URL(`.${url.pathname}`, DIST))) problem(`links to ${url.pathname}, which does not exist.`);
  }
}

for (const route of routes.keys()) if (!linked.has(route)) problems.push(`No page links to ${route}.`);

const readme = await readFile(new URL("../README.md", ROOT), "utf8");
for (const [, address] of readme.matchAll(/\]\(([^)\s]+)\)/g)) {
  const url = new URL(address, ORIGIN);
  if (url.origin === ORIGIN && !routes.has(url.pathname)) problems.push(`README.md links to ${url.pathname}, which does not exist.`);
}

const sitemap = await readFile(new URL("sitemap.xml", DIST), "utf8");
const llms = await readFile(new URL("llms.txt", DIST), "utf8");
for (const route of routes.keys()) {
  if (route === "/404.html") continue;
  if (!sitemap.includes(`<loc>${ORIGIN}${route}</loc>`)) problems.push(`The sitemap lacks ${route}.`);
  if (!llms.includes(`](${ORIGIN}${route})`)) problems.push(`llms.txt lacks ${route}.`);
}
await indexNowKey().catch((error) => problems.push(error.message));
if (!(await stat(new URL("pagefind/pagefind.js", DIST)).catch(() => null))) problems.push("The search index is missing.");

if (process.argv.includes("--release")) {
  for (const [name, value] of Object.entries(ANALYTICS)) if (!value) problems.push(`src/site.mjs has no ${name}.`);
}

if (problems.length) {
  console.error(problems.join("\n"));
  process.exitCode = 1;
} else console.log(`${pages.length} pages checked.`);
