/**
 * Tells search engines which published pages changed since the last run.
 *
 * INDEXNOW_DRY_RUN=1 prints the addresses and sends nothing.
 */

import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";

import { ORIGIN } from "../src/site.mjs";
import { builtPages, indexNowKey, ROOT } from "./pages.mjs";

const STATE = new URL(".indexnow-state.json", ROOT);
const known = JSON.parse(
  await readFile(STATE, "utf8").catch((error) => {
    if (error.code === "ENOENT") return "{}";
    throw error;
  }),
);
// Only what a reader sees counts, not the names of style and script files.
const visible = (html) => /<title>.*?<\/title>/.exec(html)?.[0] + /<main[\s\S]*<\/main>/.exec(html)?.[0];
const current = Object.fromEntries(
  (await builtPages())
    .filter(({ route }) => route !== "/404.html")
    .map(({ route, html }) => [ORIGIN + route, createHash("sha256").update(visible(html)).digest("hex")]),
);
const changed = [...new Set([...Object.keys(known), ...Object.keys(current)])].filter((url) => known[url] !== current[url]);

if (!changed.length) console.log("No page changed.");
else if (process.env.INDEXNOW_DRY_RUN) console.log(changed.join("\n"));
else {
  const key = await indexNowKey();
  const response = await fetch("https://api.indexnow.org/indexnow", {
    method: "POST",
    headers: { "Content-Type": "application/json; charset=utf-8" },
    body: JSON.stringify({
      host: new URL(ORIGIN).host,
      key,
      keyLocation: `${ORIGIN}/${key}.txt`,
      urlList: changed,
    }),
  });
  if (!response.ok) throw new Error(`IndexNow answered ${response.status}: ${await response.text()}`);
  await writeFile(STATE, `${JSON.stringify(current, null, 2)}\n`);
  console.log(`Submitted ${changed.length} addresses.`);
}
