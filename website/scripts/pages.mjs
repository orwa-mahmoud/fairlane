/** Reads the finished site from dist/. */

import { readdir, readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

export const ROOT = new URL("../", import.meta.url);
export const DIST = new URL("dist/", ROOT);

const ENTITIES = { "&amp;": "&", "&lt;": "<", "&gt;": ">", "&quot;": '"', "&#39;": "'", "&#34;": '"' };
export const plain = (text) => text.replace(/&(amp|lt|gt|quot|#39|#34);/g, (entity) => ENTITIES[entity]);

/** The IndexNow key. Its file, served at /<key>.txt, proves that the sender controls the host. */
export async function indexNowKey() {
  const file = (await readdir(fileURLToPath(DIST))).find((name) => /^[0-9a-f]{32}\.txt$/.test(name));
  if (!file) throw new Error("public/ has no IndexNow key file.");
  const key = file.replace(".txt", "");
  if ((await readFile(new URL(file, DIST), "utf8")).trim() !== key) throw new Error(`${file} must hold its own name.`);
  return key;
}

/** Every page as its route and HTML. */
export async function builtPages() {
  const files = (await readdir(fileURLToPath(DIST), { recursive: true })).filter(
    (file) => file.endsWith(".html") && !file.startsWith("pagefind"),
  );
  files.sort((one, other) => one.localeCompare(other));
  return Promise.all(
    files.map(async (file) => ({
      route: `/${file.replaceAll("\\", "/").replace(/index\.html$/, "")}`,
      html: await readFile(new URL(file, DIST), "utf8"),
    })),
  );
}
