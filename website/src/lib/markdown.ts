/** The short Markdown that answers and notes are written in: links and code, nothing else. */

import { ORIGIN } from "../site.mjs";

const ESCAPES: Record<string, string> = { "&": "&amp;", "<": "&lt;", ">": "&gt;" };

/** The text as HTML, with its links and code. */
export const inlineHtml = (text: string) =>
  text
    .replace(/[&<>]/g, (character) => ESCAPES[character]!)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\[([^[\]]+)\]\(([^()]+)\)/g, '<a href="$2">$1</a>');

/**
 * The text for reading outside the site: each link to one of its pages as a full address, and what a picture of
 * the site's own files shows in words.
 */
export const withOrigin = (markdown: string) =>
  markdown.replace(/!\[([^\]]+)\]\(\.[^)]+\)/g, "$1").replaceAll("](/", `](${ORIGIN}/`);
