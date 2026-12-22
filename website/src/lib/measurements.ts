/** Reads measured values from the performance document, so the site repeats none of them. */

import { repositoryText } from "./repository";

const text = await repositoryText("docs/performance.md");

/** The cells of the table row that starts with `label`. */
export function measured(label: string): string[] {
  const row = text.split("\n").find((line) => line.startsWith(`| ${label} |`));
  if (!row) throw new Error(`docs/performance.md has no row “${label}”.`);
  return row.split("|").slice(2, -1).map((cell) => cell.trim());
}
