/**
 * Draws the picture that a shared link shows, one for each page of dist/.
 *
 * It needs Google Chrome. Set CHROME to its program when it is not found.
 */

import { execFile } from "node:child_process";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";

import sharp from "sharp";

import { ORIGIN } from "../src/site.mjs";
import { builtPages, plain, ROOT } from "./pages.mjs";

const CHROME = process.env.CHROME ?? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const FONT = new URL("node_modules/@fontsource-variable/mona-sans/files/mona-sans-latin-wght-normal.woff2", ROOT);
const run = promisify(execFile);

/** The bars under the title: lane, start, width in pixels and colour. */
const [BACKLOG, GO, WAIT] = ["#3a5c4e", "#62d8a7", "#e6c274"];
const BARS = [
  [0, 0, 150, BACKLOG], [0, 330, 84, GO], [0, 560, 120, WAIT], [0, 900, 92, GO],
  [1, 0, 300, BACKLOG], [1, 304, 210, BACKLOG], [1, 518, 170, GO], [1, 692, 240, BACKLOG], [1, 936, 264, BACKLOG],
  [2, 0, 190, BACKLOG], [2, 194, 280, BACKLOG], [2, 478, 260, BACKLOG], [2, 742, 150, GO], [2, 896, 304, BACKLOG],
  [3, 190, 640, WAIT],
];

const bars = BARS.map(
  ([lane, left, width, colour]) =>
    `<i style="top:${490 + lane * 28}px;left:${left}px;width:${width}px;background:${colour}"></i>`,
).join("");

/** Keeps a title from ending the script that it is written into. */
const LESS_THAN = String.raw`\u003c`;

const drawing = (title) => `<!doctype html><meta charset="utf-8"><style>
@font-face { font-family: Mona; src: url("${FONT}"); font-weight: 200 900 }
body { position: relative; margin: 0; width: 1200px; height: 630px; overflow: hidden; background: #0d1c16; color: #f3f8f5; font-family: Mona }
header { display: flex; align-items: center; gap: 20px; padding: 60px 72px 0; font-size: 34px; font-weight: 650; letter-spacing: -.02em }
h1 { margin: 0; padding: 52px 72px 0; font-size: ${title.length > 44 ? 68 : 80}px; font-weight: 600; line-height: 1.08; letter-spacing: -.03em; text-wrap: balance }
i { position: absolute; height: 22px; border-radius: 5px }
</style><header><svg viewBox="0 0 28 28" width="56" height="56" fill="none" stroke-width="3"><rect width="28" height="28" rx="7" fill="#1d3a2e"/><path d="M9 21.5V8h11.5" stroke="#fff"/><path d="M10.5 14.5H18" stroke="#62d8a7"/></svg>Fairlane</header>
<h1></h1>
${bars}
<script>document.querySelector("h1").textContent = ${JSON.stringify(title).replaceAll("<", LESS_THAN)}</script>`;

const AT_ONCE = 4;
const pages = (await builtPages()).filter(({ route }) => route !== "/404.html");
const folder = await mkdtemp(join(tmpdir(), "fairlane-cards-"));
if (pages.length === 0) throw new Error("There are no pages. Run npm run build first.");
const output = new URL("public/cards/", ROOT);
await mkdir(output, { recursive: true });

async function draw({ route, html }, desk) {
  const property = (name) => plain(new RegExp(`<meta property="${name}" content="([^"]*)"`).exec(html)[1]);
  const title = property("og:title");
  const page = join(folder, `${desk}.html`);
  const picture = join(folder, `${desk}.png`);
  const profile = join(folder, `profile-${desk}`);
  await writeFile(page, drawing(title));
  await run(CHROME, [
    "--headless=new",
    `--user-data-dir=${profile}`,
    "--hide-scrollbars",
    "--allow-file-access-from-files",
    "--window-size=1200,630",
    `--screenshot=${picture}`,
    `file://${page}`,
  ]);
  const file = property("og:image").replace(`${ORIGIN}/cards/`, "");
  await sharp(picture).resize(1200, 630).jpeg({ quality: 84, mozjpeg: true }).toFile(new URL(file, output).pathname);
  return [route, title];
}

try {
  const drawn = await Promise.all(
    Array.from({ length: AT_ONCE }, async (_, desk) => {
      const done = [];
      for (let next = desk; next < pages.length; next += AT_ONCE) done.push(await draw(pages[next], desk));
      return done;
    }),
  );
  const titles = Object.fromEntries(drawn.flat().sort(([a], [b]) => a.localeCompare(b, "en")));
  await writeFile(new URL("src/data/cards.json", ROOT), `${JSON.stringify(titles, null, 2)}\n`);
  console.log(`${Object.keys(titles).length} cards drawn.`);
} finally {
  await rm(folder, { recursive: true });
}
