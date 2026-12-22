/** The short Markdown that answers and notes are written in: links and code, nothing else. */

import { ORIGIN } from "../site.mjs";

const ESCAPES: Record<string, string> = { "&": "&amp;", "<": "&lt;", ">": "&gt;" };

/** The text as HTML, with its links and code. */
export const inlineHtml = (text: string) =>
  text
    .replace(/[&<>]/g, (character) => ESCAPES[character]!)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2">$1</a>');

/** The text with each link to a page of the site written as its full address, for reading outside the site. */
export const withOrigin = (markdown: string) => markdown.replace(/\]\(\//g, `](${ORIGIN}/`);
