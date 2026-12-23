/** Write the parts of AdaptTable's core that the page uses into one file of the page. */

import { readFileSync } from "node:fs";
import { rolldown } from "rolldown";

const at = (path) => new URL(path, import.meta.url);
const core = at("node_modules/@adapttable/core/");
const { name, version } = JSON.parse(readFileSync(new URL("package.json", core), "utf8"));
const licence = readFileSync(new URL("LICENSE", core), "utf8").trim();

const bundle = await rolldown({
  input: at("table-core.js").pathname,
  treeshake: {
    propertyReadSideEffects: false,
    manualPureFunctions: ["LiveFeatureHost", "framedParts"],
  },
});
await bundle.write({
  file: at("../src/fairlane/ui/page/table-core.js").pathname,
  banner: `/*! ${name} ${version}, written by "npm run core" in ui/\n\n${licence}\n*/`,
  minify: { compress: true, mangle: false, codegen: { removeWhitespace: false } },
});
