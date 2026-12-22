/** Bring in the page, which the Python package serves too, and check that both have one version. */

import { cpSync, readFileSync, rmSync } from "node:fs";

const at = (path) => new URL(path, import.meta.url);

const { version } = JSON.parse(readFileSync(at("package.json"), "utf8"));
const python = readFileSync(at("../pyproject.toml"), "utf8").match(/^version = "(.+)"$/m)?.[1];
if (version !== python) {
  throw new Error(`fairlane-ui is ${version} and fairlane is ${python}. Give both one version.`);
}

rmSync(at("page"), { recursive: true, force: true });
cpSync(at("../src/fairlane/ui/page"), at("page"), { recursive: true });
for (const name of ["LICENSE", "NOTICE"]) cpSync(at(`../${name}`), at(name));
