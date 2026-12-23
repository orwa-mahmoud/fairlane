/** Write the parts of AdaptTable's core that the page uses into one file of the page. */

import { readFileSync, writeFileSync } from "node:fs";
import { rolldown } from "rolldown";
import { parseAst } from "rolldown/parseAst";

const at = (path) => new URL(path, import.meta.url);
const core = at("node_modules/@adapttable/core/");
const { name, version } = JSON.parse(readFileSync(new URL("package.json", core), "utf8"));
const licence = readFileSync(new URL("LICENSE", core), "utf8").trim();

const bundle = await rolldown({ input: at("table-core.js").pathname });
const { output } = await bundle.generate();

writeFileSync(
  at("../src/fairlane/ui/page/table-core.js"),
  `/*! ${name} ${version}, written by "npm run core" in ui/\n\n${licence}\n*/\n${used(output[0].code)}\n`,
);

/** Only the declarations that the exports need. A bundler keeps each one whose value it cannot judge. */
function used(code) {
  let end = 0;
  const parts = parseAst(code).body.map((node) => {
    const text = code.slice(end, node.end);
    end = node.end;
    return { text, name: (node.id ?? node.declarations?.[0].id)?.name };
  });
  const kept = new Set([parts.at(-1)]);
  // What a kept part needs joins the set, and is looked at in its turn.
  for (const { text } of kept) {
    const words = new Set(text.match(/\w+/g));
    for (const part of parts) if (words.has(part.name)) kept.add(part);
  }
  const lines = parts.filter((part) => kept.has(part)).flatMap(({ text }) => text.split("\n"));
  return lines.filter((line) => line && !line.startsWith("//#")).join("\n");
}
