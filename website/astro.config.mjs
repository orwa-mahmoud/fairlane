import { defineConfig } from "astro/config";

import { ORIGIN } from "./src/site.mjs";

export default defineConfig({
  site: ORIGIN,
  trailingSlash: "always",
  build: { format: "directory" },
  // Keeps the space between a word and a link on the next line.
  compressHTML: true,
  // Scripts stay in files, because the content security policy allows no inline ones.
  vite: { build: { assetsInlineLimit: 0 } },
  markdown: { shikiConfig: { theme: "css-variables" } },
});
